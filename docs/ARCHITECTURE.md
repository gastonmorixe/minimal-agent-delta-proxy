# Delta Proxy Architecture

`minimal-agent-delta-proxy` is a speed-up and cache layer between LLM clients and LLM providers. Today it supports one pair: minimal-agent delta envelope in, OpenAI chat completions out. The client sends only new messages and new images on each turn. The proxy rebuilds the complete OpenAI request from its cache and streams the reply back. The provider sees a standard request, so its prompt prefix cache stays warm.

The rules of the cache, with their IDs (P, S, T, C, O), are in [HYBRID-CACHE.md](HYBRID-CACHE.md). This file describes the code. Settings, environment variables, headers and operation are in the [README](../README.md). Open work is in [HYBRID-CACHE-PLAN.md](HYBRID-CACHE-PLAN.md).

## Modules

| File | Content |
| --- | --- |
| `main.rs` | Routes, the delta turn, the SSE reader, start and stop. |
| `cache.rs` | The cache coordinator: messages and images, prefix hash, RAM layer, index, disk thread. |
| `store.rs` | The `Store` trait: the contract between the coordinator and the disk engine. |
| `files.rs` | The disk engine: one self-verifying file per session and per image. |
| `stores.rs` | The marker `cache.stores`: which stores this home owns, and which deletions must finish. |
| `offline.rs` | `delta-proxy cache status`, `purge` and `reset`. |
| `monitor.rs`, `dashboard.rs` | The monitor socket, its report and the terminal view. |
| `config.rs`, `home.rs`, `jsonc.rs` | Settings, home directory and templates. |
| `headers.rs` | 3-layer header deny list, dynamic `Connection` parsing, and safe multi-value header forwarding. |
| `upstream.rs`, `auth.rs` | Upstream URL, address guard, multi-auth tenant id, proxy keys. |
| `version.rs` | The build information that `build.rs` puts into the binary. |

## System flow

The CLI selects the `generic-endpoint` provider with the `openai-chat-delta` wire surface. `UPSTREAM_URL` in the diagram is the resolved upstream: `X-Delta-Upstream`, else the default.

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

## Routes and middleware

The server listens on `127.0.0.1:<PORT>`. `build_router` makes the routes.

| Method and path | Key | Behavior |
| --- | --- | --- |
| `GET /healthz` | no | 200 with `{"ok": true}`. |
| `GET /readyz` | no | 200 with an empty body, also when the disk layer is degraded. |
| `POST /v1/chat/completions` | yes | Sends the raw body to the upstream and streams the reply back. No cache. |
| `POST /v1/delta/chat/completions` | yes | One delta turn, see below. |

A request goes through these layers in order: gzip decompression, the body limit (`max_body_mb`, thus on decompressed bytes), the proxy key check, and the monitor. So the monitor counts only requests with a valid key.

## A delta turn

1. **Parse.** Check the envelope and resolve the upstream and the tenant. Decode each upload and compare its SHA-256. Uploads are visible to this turn only, until its commit.
2. **`Cache::begin`.** Reserve the session. If another turn has it, wait up to 10 s, then continue without the reservation. Load the session and the referenced images from RAM, or ask the disk thread for them. What is absent or late is a miss.
3. **`prepare`.** Check the prefix hash, change each `image_ref` to an `image_url` part, add the new messages and build the provider body. The body shares the buffers of the history, so a large image is not copied.
4. **Send.** A failure before the reply headers gives a JSON error. Nothing is stored.
5. **Stream.** Forward the bytes and collect the assistant message. If the client disconnects, the turn ends and nothing is stored.
6. **`Cache::commit`.** After a complete reply, store the new history in RAM, ask the disk thread to save it, and wait for the save for the rest of the 3 s disk time of this turn.
7. **`delta.done`.** Send the new prefix and `cache_durable`.

CPU work on large bodies (steps 1 and 3) runs in `spawn_blocking`.

## Cache internals

### Data

- **`Msg`** is the JSON text of one message with the base64 data cut out, plus the position of each image. The positions are not in the JSON, because client content can look like a reference.
- **`Image`** is one shared buffer: the base64 text, a newline and the media type. The image file has the same payload.
- **The tenant id** (`tenant_id_with_headers`) is the SHA-256 of the upstream URL, a newline and the client `Authorization`, then one line `\n<name>:<value>` for each forwarded header of `TENANT_EXTRA_HEADERS` and `tenant_headers`, sorted by name. If neither `Authorization` nor a known auth header holds a credential, the last line is `\nx-delta-proxy-key:<hex SHA-256 of the proxy key>`. No value can hold a newline, and `x-delta-*` is never forwarded, so this line cannot be equal to a header line. `require_proxy_key` gives the digest to the handlers as a `KeyId`.
- **`Key`** is the SHA-256 of the tenant id, the kind (session or image), and the SHA-256 of the session id or of the image bytes.
- **`Entry`** is one row of the index: the RAM copy if there is one, its version and times, and what is known about its file. An entry is `saved` when the file has the same version and a sufficient TTL.

### Threads and locks

- `State` (index, RAM data, job hints, counters) is behind one `std::sync::Mutex`. Each job under it is short and does no file I/O. A panic in such a job clears RAM and starts a new scan.
- `active`, the set of sessions with a turn, has its own mutex. The order is `state`, then `active`. A `Guard` removes the session from the set when the turn ends in any way.
- One thread with the name `disk` does all file I/O. It serves reads, then one scan batch, one job of a live session and one other job, and starts again. It compares the index with the files, so the queues are only hints.
- A turn waits on a `watch` channel that changes after each disk job. `State::patience` gives the time that a turn can still wait.
- A Tokio task removes expired entries and trims RAM each 60 s. It is not on the disk thread, so a disk that hangs does not stop it.

### Files

```text
<home>/cache.stores              marker: ID, path and state of each store
<home>/cache.stores.bad          a damaged marker that a reset put aside
<store>/LOCK                     flock and format version
<store>/ID                       store ID, the same as in the marker
<store>/<tenant hash>/s<id>      one session
<store>/<tenant hash>/i<id>      one image
```

`<store>` is `<home>/cache` by default. The proxy also holds a lock on the home directory for its whole life. A file starts with a 256-byte header (fields in `files.rs`). The payload of a session (format version 2) is the message texts, then a JSON index with the length and the images of each message, then the index length as 8 little-endian bytes. The texts come first so a save hashes only the new ones. Debug builds have fault points (`DELTA_PROXY_FAULT`) for the crash tests.

### Start and stop

Start: make the home, load the settings, lock the home (wait up to 30 s), open the port, then open the store on the disk thread. The disk layer is on only with an explicit `cache.layers` or `CACHE_LAYERS`: the template of a new home is RAM only. Before the store opens, the disk thread deletes each store that the configuration does not use, also with the disk layer off. Requests do not wait for the scan. A requested file is read directly.

SIGTERM or SIGINT: close the port, wait for the open requests (up to 40 s on macOS, 120 s on other systems), then up to 15 s for unsaved entries. The last log line tells what was lost: `stopped: lost active_turns=... unsaved_sessions=... unsaved_bytes=...`. With RAM only, it counts all sessions in RAM as unsaved.

## Wire envelope

### Request (`DeltaRequest`)

| Field | Default | Meaning |
| --- | --- | --- |
| `canon` | `0` | `0` or `1`, with the same effect. Other values: 400 `bad_envelope`. |
| `session_id` | required | Not empty. The session key in the tenant. |
| `turn_id` | `""` | Returned in `delta.done`. |
| `prefix_hash`, `prefix_len` | `""`, `0` | The stored prefix to continue from. If one is set, the request is a resume. |
| `replace_from` | `null` | Accepted, not used. |
| `messages` | `[]` | The messages after the prefix, or the full history. |
| `media` | `[]` | New images: `{"sha256", "media_type", "data_b64"}`. |
| `model` | `""` | Sent to the provider. |
| `stream` | `true` | `false` gives 400 `bad_envelope`. |
| other fields | | Sent to the provider unchanged, for example `tools`. |

The proxy adds `"stream_options": {"include_usage": true}`, unless the client sends its own `stream_options`.

An image reference in `messages[].content[]`, and the part that the provider gets:

```json
{"type": "image_ref", "sha256": "<64 hex>", "media_type": "image/png", "detail": "high"}
{"type": "image_url", "image_url": {"url": "data:image/png;base64,<data>", "detail": "high"}}
```

`media_type` and `detail` are optional. Without `media_type`, the proxy uses the type of the upload in this request, else the stored type.

### Session matching

- **Resume:** the stored session must have at least `prefix_len` messages, and their hash must equal `prefix_hash`. A shorter prefix than the stored one is a rewind. The commit then replaces the later messages.
- **No prefix:** `messages` is the full history and replaces the session.

### Trailer (`DeltaDone`)

```json
{"type": "delta.done", "turn_id": "turn-1", "prefix_hash": "<64 hex>", "prefix_len": 4, "usage": {"total_tokens": 155}, "cache_durable": true}
```

| Result | `prefix_len`, `prefix_hash` | `cache_durable` |
| --- | --- | --- |
| Stored, and saved on disk | the new prefix | `true` |
| Stored in RAM, not or not yet on disk | the new prefix | `false` |
| Not stored in any layer | `0`, `""` | `false` |

In the last case the reply is still complete. The client sends its full history on the next turn.

### Prefix hash

`PrefixHash` is the SHA-256, as 64 lowercase hex digits, of the JSON array of the messages. The JSON has no whitespace and has sorted keys. The hex SHA-256 of the image bytes replaces the base64 data of each `data:` image. All other fields count: media type, `detail` and unknown fields. An `image_ref` hashes as the `image_url` part that it becomes. Base64 text that a standard encoder would not write stays in the message as text. The hash grows with the history, so one run over the prefix is enough for a turn.

## Streaming

A task reads the upstream and writes to a channel of 32 items. The response has `cache-control: no-cache`, `x-accel-buffering: no` and `x-delta-proxy: 1`.

- A reply is complete after `[DONE]` or a `finish_reason` that is not empty. The task reads on, because usage can follow: to the end of the stream, but at most 100 ms after `[DONE]`.
- Before that point, an error event, an event with cut JSON, a limit, a timeout or the end of the stream fails the turn: one SSE error event, then a transport error, no `delta.done`, no commit.
- Before that point, `SseReader` holds back an incomplete line. That line can be an error event with a credential, and the proxy knows this only at its end.
- SSE joins the `data:` lines of one event. So `SseReader` also holds back a `data:` line with cut JSON, and the lines after it, until the blank line or the end of the body. Then it checks the joined data. If that is not JSON, it checks each line alone, and a line with cut JSON is a fault. Any other line, such as complete JSON, `[DONE]` or plain text, is not held back for this check: more lines cannot make JSON of plain text.
- After that point, a fault only ends the reading. The turn is committed. `SseReader` forwards a `data:` line as soon as its content is stored, because the reading can end before the blank line. It holds back all other lines until the blank line of their event, so the client does not get an error event.
- `delta.done` and the error event always start after a blank line, also if the upstream did not send one.

`AssistantAccumulator` reconstructs the stored assistant message cleanly:

1. Lazy initialization: `ensure_assistant()` creates `{"role": role, "content": ""}` only when non-empty `content`, non-empty `reasoning_content`, or a non-empty `tool_calls` array arrives. An empty stream yields `None` and appends no message.
2. `role`: updates only when `delta.role` is a non-empty string.
3. `content` and `reasoning_content`: concatenate non-empty string deltas. `reasoning_content` is added to the JSON object only when seen.
4. `tool_calls`: an `index` of 128 or more ends the stream with an error and no commit. Else it grows the array by `call.index` (default `0`) with `{"id":"","type":"function","function":{"name":"","arguments":""}}`. Empty strings in `id`, `type`, `function.name`, and `function.arguments` are ignored via `.filter(|s| !s.is_empty())` so follow-up streaming chunks cannot overwrite `id` or `type` with `""`.

`delta.done` newline framing protects SSE parsers when upstream omits trailing blank lines after `data: [DONE]`:

1. The stream loop tracks `trailing_newlines: u8` across chunks (initialized to `2`, ignoring `\r`, clamped to `0..=2`).
2. Before formatting `delta.done`, it picks separator `sep`: `"\n\n"` when `trailing_newlines == 0`, `"\n"` when `trailing_newlines == 1`, and `""` when `trailing_newlines >= 2`.
3. It sends `{sep}data: <DeltaDone JSON>\n\n`, guaranteeing a full SSE event boundary after `[DONE]`.

## Errors

| Status | Code | Cause |
| --- | --- | --- |
| 400 | `bad_envelope` | Bad JSON or a field of a wrong type (the content type is not checked), unknown `canon`, empty `session_id`, `stream: false`, bad base64, or an upload with a wrong SHA-256. |
| 400 | `bad_upstream` | The upstream URL is invalid, duplicate, absent, or on a blocked address. The message names no address. |
| 400 | `bad_headers` | Duplicate `Authorization`, forbidden or invalid `Connection` token, non-ASCII value in an auth header, or a header over a limit (see "Forwarded headers" in the README). |
| 401 | `unauthorized` | `X-Delta-Proxy-Key` is absent, duplicate, or wrong. |
| 409 | `session_unknown` | A resume of a session that no layer has, or that the disk did not give in time. |
| 409 | `prefix_mismatch` | `prefix_len` is too large or `prefix_hash` is different. `prefix_len` in the body is the stored length. The body never holds the stored hash. |
| 413 | none | The body is over `max_body_mb`. |
| 422 | `media_missing` | An `image_ref` has no `sha256`, or its image is not in this request and not in the cache. |
| 500 | `internal_error` | A panic in the work of this turn. |
| 502 | `upstream_unreachable` | The connection to the upstream failed. |
| 502 | `upstream_error` | Another send failure. |
| 504 | `upstream_timeout` | No response headers in time. |
| upstream status | provider code or `upstream_error` | The upstream refused the request. A 4xx or 5xx keeps its status and `retry-after`. Any other status gives 502. |
| 200, then an SSE error event | `upstream_timeout`, `upstream_too_large`, `upstream_error` | The delta stream failed before the reply was complete. |

Errors have the form `{"error": {"code", "message"}}`. The two 409 codes have `"type": "delta_conflict"` and no message. A refusal by the upstream has `"type": "upstream_error"` and `upstream_status`. Its `code` is the provider code only if the rule for a provider word below permits it. Its message is cut to 1 KiB. Before the cut, the proxy redacts the values of the credential headers that it sent (`Authorization`, the known auth headers, `tenant_headers`, and each name that `is_credential_name` finds, such as `x-my-key`), and the user, password and query values of the URL that it called. It does not redact a value shorter than 8 bytes. With a gateway header, the called URL has no user and password, so those of `UPSTREAM_URL` are not redacted. The other known limits are in the [changelog](../CHANGELOG.md). After 409 or 422, the client sends its full history with all images.

If the delta stream fails because the provider sent an error event, `error` has up to three more fields. `code` stays `upstream_error` and the message stays fixed: the proxy does not send the message of the provider.

| Field | Value |
| --- | --- |
| `provider_code` | The `error.code` of the provider, a string or a whole number, for example `"insufficient_quota"` or `402`. |
| `provider_type` | The `error.type` of the provider. |
| `type` | One word to classify the error by: the provider code, else the provider type. A code that is an HTTP status becomes an error word: 400 `invalid_request_error`, 401 `authentication_error`, 402 `billing_error`, 403 `permission_error`, 404 `not_found_error`, 413 `request_too_large`, 429 `rate_limit_error`, 5xx `api_error`. |

A field is absent if the proxy does not permit its value. A permitted provider word:

1. Has 1 to 64 letters, digits, `_`, `-` or `.`.
2. Has at most 6 digits, and in each part between `_`, `-` and `.` the letters come before the digits. A part of a random key usually breaks this rule.
3. Has no 8 bytes in a row in common with a credential of the request or the upstream URL, in any case. The known codes `billing_error`, `context_length_exceeded`, `insufficient_quota`, `invalid_api_key` and `rate_limit_exceeded` do not need this check.
4. Is not a proxy code.

A part of a credential with fewer than 8 bytes can pass. A timeout, a limit or a cut stream has none of the three fields.

A cache fault has no error code. It can only cause a miss, or `cache_durable: false`.

## Monitor

`monitor.rs` listens on `<home>/monitor.sock` (mode `0600`) and writes one text report per connection. The first line has the build of the server and `restart_safe`. `Cache::report` does not wait for the state lock: if it is busy, the report shows the last snapshot. The README explains the values.
