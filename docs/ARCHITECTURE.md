# Delta Proxy Architecture

## Cache configuration and limits

`home.rs` writes an explicit `ram,disk` list only in a new or empty home. A missing config in a nonempty home gets a RAM-only template. `config.rs` selects RAM alone if neither `CACHE_LAYERS` nor `cache.layers` supplies a list. This prevents an upgrade from silently saving prompts. See [privacy and upgrade instructions](../README.md#cache-privacy-and-upgrades).

Environment values override JSONC fields at startup. Arrays replace the whole list. The loader rejects unknown cache fields, repeated layers, invalid sizes, and thresholds outside `0 < low_pct < high_pct < 100`. It resolves relative disk paths under the home without opening the store. The disk backend must check filesystem safety.

Each layer accepts optional `max_age_secs`, `max_entry_mib`, `tenant_max_mib` and `media_max_mib`. Omission means no extra limit. One MiB is 1,048,576 bytes. `sweep_secs` defaults to 60 and `disk.checkpoint_mib` to 64. These settings pass through configuration validation. That does not establish bounded cleanup, exact quota enforcement or a hard limit on peak space during a commit. Do not depend on automatic recovery, offline purge or reset tools. The [implementation plan](HYBRID-CACHE-PLAN.md) lists the remaining acceptance checks.

Disk is authoritative in either hybrid order. `promote` controls RAM copies on disk reads, not write order. Only `require_disk` is accepted. A successful disk turn must commit before `delta.done`. RAM-only state is lost on restart. The cache does not store provider KV tensors. The lock diagrams and direct map operations below describe the original RAM path, not the disk transaction.

`minimal-agent-delta-proxy` is a speed-up and cache layer between LLM clients and LLM providers (see the README for the positioning). Today it supports one pair: minimal-agent delta envelope in, OpenAI chat completions out (`src/main.rs`, with `auth.rs`, `config.rs`, `home.rs`, `jsonc.rs`, `upstream.rs`). The client sends only new messages and new media blobs on each turn. The proxy uses tenant-scoped session and media state to rebuild the complete OpenAI request body and stream the upstream response back. Upstream sees a standard OpenAI request, so prompt prefix caching stays warm.

## System Flow

The CLI selects the `generic-endpoint` provider with the `openai-chat-delta` wire surface and sends compact delta envelopes to `delta-proxy`. The proxy expands media references, prepends the stored prefix, forwards a full OpenAI request to the resolved upstream (`X-Delta-Upstream`, else `UPSTREAM_URL`), and appends a `delta.done` Server-Sent Events (SSE) frame after upstream completes. The diagrams below write `UPSTREAM_URL` for the resolved upstream.

```text
┌──────────┐              ┌──────────────────┐                    ┌─────────────┐                   ┌──────────────┐
│ CLI Host │              │ generic-endpoint │                    │ delta-proxy │                   │ Upstream API │
└─────┬────┘              └─────────┬────────┘                    └──────┬──────┘                   └───────┬──────┘
      │                             │                                    │                                  │
      │  openai-chat-delta + auth   │                                    │                                  │
      │─────────────────────────────▶                                    │                                  │
      │                             │                                    │                                  │
      │                             │  POST /v1/delta/chat/completions   │                                  │
      │                             │────────────────────────────────────▶                                  │
      │                             │                                    │                                  │
      │                             │                                    │  POST UPSTREAM_URL (full body)   │
      │                             │                                    │──────────────────────────────────▶
      │                             │                                    │                                  │
      │                             │                                    │        SSE chunks + DONE         │
      │                             │                                    ◀╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌│
      │                             │                                    │                                  │
      │                             │  SSE chunks + DONE + delta.done    │                                  │
      │                             ◀╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌│                                  │
      │                             │                                    │                                  │
┌─────┴────┐              ┌─────────┴────────┐                    ┌──────┴──────┐                   ┌───────┴──────┐
│ CLI Host │              │ generic-endpoint │                    │ delta-proxy │                   │ Upstream API │
└──────────┘              └──────────────────┘                    └─────────────┘                   └──────────────┘
```

## HTTP Routes and Middleware

The server binds `127.0.0.1:<PORT>` (default `8787`) with an Axum `Router` built in `build_router`.

| Method and Path | Handler | Behavior |
| --- | --- | --- |
| `GET /healthz` | `healthz` | Returns `200 OK` with `{"ok": true}`. |
| `POST /v1/chat/completions` | `passthrough` | Forwards the raw body to the resolved upstream with resolved auth headers and streams the response back with `x-delta-proxy: 1`. |
| `POST /v1/delta/chat/completions` | `delta` | Validates the delta envelope, updates the media cache, verifies the session prefix, rebuilds the full request, streams SSE, commits state, and emits `delta.done`. |

Middleware layers wrap the router in Axum outer-to-inner execution order:

1. `tower_http::decompression::RequestDecompressionLayer::new()` runs first on incoming requests. `Cargo.toml` enables the `decompression-gzip` feature, so gzip-compressed request bodies decompress before body extraction.
2. `axum::extract::DefaultBodyLimit::max(max_body)` runs inside decompression (`max_body = MAX_BODY_MB * 1024 * 1024`, default `90` MiB). Enforcing the limit after decompression caps both raw JSON bodies and decompressed gzip payloads.

## Request Lifecycle in `delta`

```text
 ┌─────────────────────────────────────────────────────────────┐
 │ 1. Middleware: RequestDecompressionLayer (gzip)             │
 │    then DefaultBodyLimit (MAX_BODY_MB, default 90 MiB)      │
 └─────────────────────────────────────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐
 │ 2. Validate envelope & media (outside locks)                │  err  ┌────────────────────────────┐
 │    canon in {0, 1}, session_id non-empty,                   │------>│ 400 bad_envelope           │
 │    base64 decode + SHA-256 check on req.media[]             │       └────────────────────────────┘
 └─────────────────────────────────────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐
 │ 3. Lock App.media (released before sessions lock)           │
 │    ingest -> TTL evict -> hit refresh -> LRU cap evict      │
 │    -> clone only hashes referenced in req.messages          │
 └─────────────────────────────────────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐  409  ┌────────────────────────────┐
 │ 4. Lock App.sessions                                        │------>│ 409 delta_conflict         │
 │    TTL evict (keep in_flight) -> check in_flight            │       │ (in_flight/prefix/unknown) │
 │    -> verify prefix_hash -> expand_refs                     │       └────────────────────────────┘
 │    -> set in_flight=true + create InFlightGuard             │  422  ┌────────────────────────────┐
 │    (RAII Drop clears in_flight on cancel/panic)             │------>│ 422 media_missing          │
 └─────────────────────────────────────────────────────────────┘       └────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐       ┌────────────────────────────┐
 │ 5. Build full OpenAI body & POST UPSTREAM_URL               │  err  │ release + disarm           │
 │    model, messages, stream, include_usage=true, rest        │------>│ 502 or upstream status     │
 └─────────────────────────────────────────────────────────────┘       └────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐
 │ 6. Spawn stream task: tokio::select! (biased)               │ abort ┌────────────────────────────┐
 │    tx.closed() abort guard | upstream SSE chunks            │------>│ in_flight=false            │
 │    apply_sse_line -> AssistantAccumulator + usage           │       │ skip commit, disarm        │
 └─────────────────────────────────────────────────────────────┘       └────────────────────────────┘
                                |
                                v
 ┌─────────────────────────────────────────────────────────────┐
 │ 7. Commit & finish (EOF with stream_ok=true)                │
 │    Lock App.sessions -> save messages + prefix_hash         │
 │    -> in_flight=false, disarm -> emit delta.done            │
 └─────────────────────────────────────────────────────────────┘
```

## Concurrency Model

### `App` State and Lock Ordering

`App` holds shared immutable configuration (`Config`), a `reqwest::Client` (with a 15-second connect timeout), and two async mutexes:

1. `sessions: tokio::sync::Mutex<HashMap<String, Session>>`
2. `media: tokio::sync::Mutex<HashMap<String, MediaEntry>>`

Lock discipline in `delta` is strict and never nested:

1. Base64 decoding and SHA-256 verification of `req.media` run outside both locks.
2. `App.media` is locked, updated, evicted, and queried for only the hashes referenced by `req.messages`. The guard drops at the end of the block.
3. `App.sessions` is locked only after `App.media` is unlocked.
4. `App.sessions` is dropped before the upstream `reqwest` call starts, and acquired again only to release `in_flight` or commit the completed turn.

Because the two mutexes are never held together, lock-order deadlocks cannot occur.

### `InFlightGuard` RAII Drop Safety

Each `Session` carries an `in_flight: bool` flag so concurrent requests on the same `session_id` fail fast with `409 turn_in_flight`. As soon as `delta` sets `in_flight = true`, it constructs `InFlightGuard::new(app.clone(), req.session_id.clone())`.

1. On normal upstream error, non-2xx status, stream abort, or normal commit, the code sets `in_flight = false` and calls `guard.disarm()`.
2. When streaming starts, `guard` moves into the spawned Tokio task.
3. If a handler or spawned task is cancelled or panics while `active` is still `true`, `Drop` runs. It first tries `self.app.sessions.try_lock()` to clear `in_flight` synchronously. If the mutex is contended, it spawns a cleanup task on `tokio::runtime::Handle::try_current()` that awaits `release(&app, &sid)`.

## Wire Envelope Schema

### Request (`DeltaRequest`)

| Field | Type | Default / Rule | Meaning |
| --- | --- | --- | --- |
| `canon` | `u32` | `0` (must be `0` or `1`) | Canonicalization version. Other values return `400 bad_envelope`. |
| `session_id` | `string` | Required, non-empty | Session key in `App.sessions`. Empty returns `400 bad_envelope`. |
| `turn_id` | `string` | `""` | Client turn identifier echoed in `delta.done`. |
| `prefix_hash` | `string` | `""` | Bare 64-character lowercase hex SHA-256 of the expected prefix. |
| `prefix_len` | `usize` | `0` | Number of stored messages to keep before appending `messages`. |
| `replace_from` | `usize \| null` | `null` | Accepted on the wire for forward compatibility, currently unused. |
| `messages` | `array<object>` | `[]` | New tail messages to append (or full conversation when `prefix_hash` is empty and `prefix_len == 0`). |
| `media` | `array<MediaIn>` | `[]` | New media blobs to ingest: `{"sha256", "media_type", "data_b64"}`. |
| `model` | `string \| null` | `null` (`""` upstream) | Forwarded as `model` in the upstream body. |
| `stream` | `bool \| null` | `null` (`true` upstream) | Forwarded as `stream` in the upstream body. |
| extra fields (`rest`) | `map<string, any>` | Flattened | Additional OpenAI fields (for example `tools`, `temperature`, `max_tokens`) copied verbatim into the upstream body. |

Before copying `rest`, the proxy inserts `"stream_options": {"include_usage": true}` into the upstream request body so upstream reports token usage in the SSE stream.

Inside `messages[].content[]`, clients can send compact image references:

```json
{"type": "image_ref", "sha256": "<64-char lowercase hex>", "detail": "high"}
```

`expand_refs` replaces each `image_ref` with a standard OpenAI `image_url` part (`detail` is preserved when present):

```json
{"type": "image_url", "image_url": {"url": "data:<media_type>;base64,<data_b64>", "detail": "high"}}
```

### Session Matching Rules

1. Existing session with `!prefix_hash.is_empty()` or `prefix_len > 0`: verifies `!s.in_flight`, checks `prefix_len <= s.messages.len()` and `prefix_hash(&s.messages[..prefix_len]) == req.prefix_hash`, slices `s.messages[..prefix_len]`, expands `req.messages`, and appends them. This supports both append-only turns and prefix rewind.
2. Existing session with empty `prefix_hash` and `prefix_len == 0`: verifies `!s.in_flight` and replaces the full session message list with the expanded `req.messages`.
3. Unknown session (`None`): rejects with `409 session_unknown` if `prefix_len > 0` or `!prefix_hash.is_empty()`. Otherwise inserts a new `Session` with `in_flight: true` and uses expanded `req.messages` as the full list.

### Response Trailer (`DeltaDone`)

After a clean upstream stream ends, the proxy emits one trailing SSE data event:

```json
{
  "type": "delta.done",
  "turn_id": "turn-1",
  "prefix_hash": "<64-char lowercase hex>",
  "prefix_len": 4,
  "usage": { "prompt_tokens": 120, "completion_tokens": 35, "total_tokens": 155 }
}
```

## `prefix_hash` Canonicalization

`prefix_hash(messages)` produces a bare 64-character lowercase hexadecimal SHA-256 digest (no `sha256:` prefix):

1. `hashable_message` clones each message and inspects `content` when it is an array.
2. For each part with `type == "image_url"` whose `image_url.url` contains `;base64,`, it decodes the standard base64 payload into raw bytes, hashes the raw bytes with SHA-256, and replaces the part with `{"type": "image", "sha256": "<64-char lowercase hex>"}`.
3. Because only the raw image bytes are hashed, `prefix_hash` is invariant across MIME type labels, `detail` settings, and `image_ref` vs `image_url` wire forms.
4. `canonical` serializes the array with no whitespace and lexicographically sorted object keys at every nesting depth (`keys.sort()`).
5. `sha256_hex` hashes the UTF-8 bytes of the canonical JSON string.

## Media Cache Eviction and Lookup

A new `image_ref` needs a valid upload or a live media entry for the same tenant. An expanded session already contains the data URL. Expiry of the separate media entry does not remove the image from that session. Account for both copies when you plan storage and data removal.

The old 256 MiB media default no longer applies. An explicit `media_cap_mb` sets only `cache.ram.media_max_mib`. The loader rejects both spellings at the same level.

## Streaming, `AssistantAccumulator`, and `delta.done` Framing

Upstream streaming runs inside a spawned Tokio task writing to a bounded `mpsc::channel(32)` wrapped in `ReceiverStream`:

1. Response headers are `content-type: text/event-stream`, `cache-control: no-cache`, `x-accel-buffering: no`, and `x-delta-proxy: 1`.
2. The receive loop uses `tokio::select! { biased; _ = tx.closed() => ..., item = s.next() => ... }`. Polling `tx.closed()` first aborts upstream consumption immediately when the client disconnects, sets `stream_ok = false`, clears `in_flight`, and skips committing the partial turn.
3. Each chunk is forwarded downstream verbatim while complete `\n`-terminated SSE lines (plus any residual `buf` at clean EOF) pass to `apply_sse_line`.
4. `apply_sse_line` strips `data:`, records non-null top-level `usage`, and feeds `choices[0].delta` into `AssistantAccumulator`. A non-null top-level `error` fails the stream.
5. A reply is complete after `[DONE]` or a non-empty `choices[0].finish_reason`. The loop still reads to EOF, because a usage chunk can follow the `finish_reason`. A clean EOF without one of the two is a cut reply: it fails with `upstream_error`, with no commit and no `delta.done`.

`AssistantAccumulator` reconstructs the stored assistant message cleanly:

1. Lazy initialization: `ensure_assistant()` creates `{"role": role, "content": ""}` only when non-empty `content`, non-empty `reasoning_content`, or a non-empty `tool_calls` array arrives. An empty stream yields `None` and appends no message.
2. `role`: updates only when `delta.role` is a non-empty string.
3. `content` and `reasoning_content`: concatenate non-empty string deltas. `reasoning_content` is added to the JSON object only when seen.
4. `tool_calls`: an `index` of 128 or more ends the stream with an error and no commit. Else it grows the array by `call.index` (default `0`) with `{"id":"","type":"function","function":{"name":"","arguments":""}}`. Empty strings in `id`, `type`, `function.name`, and `function.arguments` are ignored via `.filter(|s| !s.is_empty())` so follow-up streaming chunks cannot overwrite `id` or `type` with `""`.

`delta.done` newline framing protects SSE parsers when upstream omits trailing blank lines after `data: [DONE]`:

1. The stream loop tracks `trailing_newlines: u8` across chunks (initialized to `2`, ignoring `\r`, clamped to `0..=2`).
2. Before formatting `delta.done`, it picks separator `sep`: `"\n\n"` when `trailing_newlines == 0`, `"\n"` when `trailing_newlines == 1`, and `""` when `trailing_newlines >= 2`.
3. It sends `{sep}data: <DeltaDone JSON>\n\n`, guaranteeing a full SSE event boundary after `[DONE]`.

## Error Status and Code Reference

| HTTP Status | Body Shape | Trigger |
| --- | --- | --- |
| `401 Unauthorized` | `{"error": {"code": "unauthorized", "message": "..."}}` | `X-Delta-Proxy-Key` is missing, empty or wrong, on any route except `GET /healthz`. Keys are compared by sha256, in constant time. |
| `400 Bad Request` | `{"error": {"code": "bad_upstream", "message": "..."}}` | `X-Delta-Upstream` is not a valid `http` or `https` URL, it is absent and no default upstream (`UPSTREAM_URL` or `default_upstream_url`) is set, or the upstream host is on a blocked address (IP literal, or a name that resolves to one) and the host is not in `upstream_allow_private_hosts`. The message names no address. |
| `400 Bad Request` | `{"error": {"code": "bad_envelope", "message": "..."}}` | `canon` not in `{0, 1}`, empty `session_id`, invalid base64 in `media[].data_b64`, or `media[].sha256` mismatch against decoded bytes, or `stream: false` on the delta route (`"stream must be true"`). |
| `409 Conflict` | `{"error": {"code": "turn_in_flight", "type": "delta_conflict"}, "prefix_len": N}` | Another turn is currently in flight for `session_id`. |
| `409 Conflict` | `{"error": {"code": "prefix_mismatch", "type": "delta_conflict"}, "prefix_len": N}` | `prefix_len` exceeds stored session length or `prefix_hash` differs from stored prefix hash. A 409 never holds `prefix_hash`: it is the only check on continue. |
| `409 Conflict` | `{"error": {"code": "session_unknown", "type": "delta_conflict"}}` | `session_id` is absent (or expired) and request supplied `prefix_len > 0` or non-empty `prefix_hash`. |
| `422 Unprocessable Entity` | `{"error": {"code": "media_missing", "message": "..."}}` | An `image_ref` lacks a non-empty `sha256`, or the hash is absent from the media cache. |
| `502 Bad Gateway` | `{"error": {"code": "upstream_unreachable", "message": "upstream is unreachable"}}` | The connect to the resolved upstream failed (on `passthrough` or `delta`). `delta` releases `in_flight` and disarms `InFlightGuard`. The reply holds no URL and no `reqwest` text: the detail goes to stderr only. |
| `504 Gateway Timeout` | `{"error": {"code": "upstream_timeout", "message": "upstream timed out"}}` | The upstream sent no response headers in time (idle or total timeout). |
| `502 Bad Gateway` | `{"error": {"code": "upstream_error", "message": "upstream failed"}}` | Any other send failure. |
| `200` SSE, then error | `data: {"error": {"code": "upstream_timeout" \| "upstream_too_large" \| "upstream_error", "message": "upstream stream failed"}}` | The delta stream failed after the headers: a timeout, a cap (line, reply size, tool call index), an upstream error event, a reply with no `[DONE]` and no `finish_reason`, or a broken upstream stream. No `delta.done`, no commit. `in_flight` is cleared before the error event, so a retry right after it does not get 409 `turn_in_flight`. |
| Upstream non-2xx | `{"error": {"code", "type": "upstream_error", "message", "upstream_status": <n>}}` | Both routes. A 4xx or 5xx keeps its status and `retry-after`, because the client classifies by them (429 rate limit, 401 auth, 400 or 413 context length, 5xx overload). Any other status (a redirect) gets 502. `code` is the provider `error.code` or `error.type` when it is a short word and not a proxy code, else `upstream_error`. `message` is the provider `error.message` cut to 1 KiB, else `upstream returned <n>`. The proxy reads at most 64 KiB of the body in at most 5 s, logs 1 KiB with the client key redacted, and drops the rest. |

Axum also rejects payloads larger than `MAX_BODY_MB` with `413 Payload Too Large` and malformed JSON envelopes before `delta` runs.

## Environment Variables and Headers

### Environment Variables

| Variable | Default | Behavior |
| --- | --- | --- |
| `PORT` | `8787` | Listen port on `127.0.0.1`. |
| `DELTA_PROXY_HOME` | `$HOME/.minimal-agent/delta-proxy` | Home dir: `config.jsonc`, `keys/proxy-keys.jsonc`, `logs/`. Files are JSONC. Env vars win over `config.jsonc`. |
| `DELTA_PROXY_KEY` | unset | Comma-separated proxy keys, added to `keys/proxy-keys.jsonc`. With no enabled key, every route except `GET /healthz` returns 401. |
| `UPSTREAM_URL` | unset (no built-in default) | Default upstream when `X-Delta-Upstream` is absent. A base URL gets `/chat/completions` appended. |
| `UPSTREAM_KEY` | unset | Upstream bearer token. Empty string is treated as unset. Sent as `Authorization: Bearer <UPSTREAM_KEY>` only when the client sends no `Authorization` and no `X-Delta-Upstream`. |
| `MAX_BODY_MB` | `90` | Maximum decompressed request body size in MiB (`DefaultBodyLimit`). |
| `SESSION_TTL_SECS` | `86400` | Idle session TTL in seconds (24 hours), and the maximum for `x-delta-session-ttl`. Each session keeps its own TTL. In-flight sessions are never evicted. |
| `MEDIA_TTL_SECS` | `86400` | Media cache entry TTL in seconds (24 hours), and the maximum for `x-delta-media-ttl`. Each entry keeps its own TTL. |
| `MEDIA_CAP_MB` | unset | Legacy alias for `CACHE_RAM_MEDIA_MAX_MIB`. It does not limit disk storage. |
| `UPSTREAM_IDLE_TIMEOUT_SECS` | `300` | Longest wait for the next upstream bytes (headers or a body chunk). 300 s leaves room for a reasoning model that sends nothing before its first token. A stall ends the delta stream with an SSE error event `upstream_timeout`, and nothing is committed. |
| `UPSTREAM_TOTAL_TIMEOUT_SECS` | `900` | Longest time for one upstream request, from connect to the last byte, on the delta and the passthrough route. Same failure as the idle timeout. |
| `MAX_RESPONSE_MB` | `64` | Cap on the bytes of one upstream reply on the delta route. Over the cap: SSE error event `upstream_too_large`, no commit. |
| `UPSTREAM_ALLOW_PRIVATE_HOSTS` | empty | Comma list of exact hosts (`host` matches every port, `host:port` one port) that may be on a loopback, private, link-local or other blocked address (self-host). Every other host keeps the guard. See "Upstream address guard". The old `UPSTREAM_ALLOW_PRIVATE` refuses to start. |

### Request and Response Headers

| Header | Direction | Default / Rule | Meaning |
| --- | --- | --- | --- |
| `X-Delta-Proxy-Key` | Request | Required, except `GET /healthz` | Proxy key. Missing or wrong: 401 `unauthorized`. Never forwarded. |
| `X-Delta-Upstream` | Request | `UPSTREAM_URL` | Upstream for this request (`http` or `https`). Invalid, absent with no default, or on a blocked address: 400 `bad_upstream`. Never forwarded. |
| `Authorization` | Request | Optional | Forwarded to upstream unchanged. Sessions and media are scoped by a tenant id: sha256 of the resolved upstream URL and this value. |
| `Content-Encoding` | Request | Optional (`gzip`) | Gzip bodies are decompressed by `RequestDecompressionLayer` before `DefaultBodyLimit`. |
| `x-delta-session-ttl` | Request | `SESSION_TTL_SECS` | TTL in seconds of the session of this request only, stored in the session, clamped to `60..=SESSION_TTL_SECS`. The sweep uses the TTL of each session, so one client cannot evict another. |
| `x-delta-media-ttl` | Request | `MEDIA_TTL_SECS` | TTL in seconds of the media entries that this request writes or uses, stored in each entry, clamped to `60..=MEDIA_TTL_SECS`. |
| `x-delta-proxy` | Response | `1` | Set on streaming responses from both `/v1/chat/completions` and `/v1/delta/chat/completions`. |
