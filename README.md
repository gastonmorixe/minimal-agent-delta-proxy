# minimal-agent-delta-proxy

A small Rust proxy for OpenAI-compatible chat endpoints. The client sends only new messages and new media. The proxy keeps the conversation and the media bytes in memory, rebuilds the full upstream body, and forwards it.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full architecture, wire envelope schema, lock ordering, eviction rules, and error codes.

## Endpoints

| Method and Path | Behavior |
| --- | --- |
| `GET /healthz` | Health check returning `{"ok": true}`. |
| `POST /v1/chat/completions` | Plain passthrough to `UPSTREAM_URL`. |
| `POST /v1/delta/chat/completions` | Stateful delta envelope endpoint with SSE streaming and `delta.done` trailer. |

## Environment Variables

| Name | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8787` | Listen port on `127.0.0.1`. |
| `UPSTREAM_URL` | `https://inference.compute.cheap/v1/chat/completions` | Upstream OpenAI-compatible chat endpoint. |
| `UPSTREAM_KEY` | none | Upstream bearer token (empty is treated as unset). When unset, the client `Authorization` header passes through. |
| `MAX_BODY_MB` | `16` | Decompressed request body cap in MiB (after gzip decompression). |
| `SESSION_TTL_SECS` | `86400` | Default idle session lifetime in seconds. Active in-flight sessions are not evicted. |
| `MEDIA_TTL_SECS` | `86400` | Default media cache entry lifetime in seconds. |
| `MEDIA_CAP_MB` | `256` | Media cache LRU byte cap in MiB. |

## Headers

| Header | Direction | Default / Rule | Meaning |
| --- | --- | --- | --- |
| `Authorization` | Request | Optional | Forwarded to upstream when `UPSTREAM_KEY` is unset or empty. |
| `Content-Encoding` | Request | Optional (`gzip`) | Gzip-encoded bodies decompress automatically before body limit checks. |
| `x-delta-session-ttl` | Request | `SESSION_TTL_SECS` | Per-request idle session lifetime in seconds (clamped to 1 s to 30 days). |
| `x-delta-media-ttl` | Request | `MEDIA_TTL_SECS` | Per-request media cache lifetime in seconds (clamped to 1 s to 30 days). |
| `x-delta-proxy` | Response | `1` | Added to streaming responses from passthrough and delta routes. |

## Build and Run

```bash
cargo build --release
PORT=8787 UPSTREAM_URL=https://inference.compute.cheap/v1/chat/completions ./target/release/delta-proxy
```

## Use with the CLI

The CLI reaches this proxy through the `generic-endpoint` provider plugin and the `openai-chat-delta` wire surface. The `--proxy-speedup-endpoint`, `--proxy-speedup-key` and `--proxy-speedup-surface` flags set the endpoint, the key and the surface. See the [CLI README](https://github.com/gastonmorixe/minimal-agent-cli/blob/main/README.md#delta-proxy) for the flags and their env vars, and the [ma-llm-generic-endpoint-plugin README](https://github.com/gastonmorixe/minimal-agent-plugins/blob/main/ma-llm-generic-endpoint-plugin/README.md) for the plugin and the delta surface.

## License

Copyright (c) 2025-2026 Gaston Morixe. All rights reserved.

This software is proprietary and confidential. No license is granted to use,
copy, modify, merge, publish, distribute, sublicense, or sell copies of the
software except as expressly authorized in writing by the copyright holder.
