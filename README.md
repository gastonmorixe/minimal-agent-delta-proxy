# minimal-agent-delta-proxy

A small Rust proxy for OpenAI-compatible chat endpoints. The client sends
only new messages and new media. The proxy keeps the conversation and the
media bytes, rebuilds the full upstream body, and forwards it.

- `GET /healthz`: health check.
- `POST /v1/chat/completions`: plain passthrough.
- `POST /v1/delta/chat/completions`: delta envelope. See
  `research/2026-12-20-delta-proxy/RESEARCH.md`.

## Env

| Name | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8787` | listen port on 127.0.0.1 |
| `UPSTREAM_URL` | `https://inference.compute.cheap/v1/chat/completions` | upstream chat endpoint |
| `UPSTREAM_KEY` | none | upstream bearer key. Else the client `Authorization` header is passed through |
| `MAX_BODY_MB` | `16` | request body cap |
| `SESSION_TTL_SECS` | `86400` | idle session lifetime |
| `MEDIA_TTL_SECS` | `86400` | media cache lifetime |
| `MEDIA_CAP_MB` | `256` | media cache byte cap |

## Per-request headers

| Header | Default | Meaning |
| --- | --- | --- |
| `x-delta-session-ttl` | `SESSION_TTL_SECS` | idle session lifetime in seconds (1 s to 30 days) |
| `x-delta-media-ttl` | `MEDIA_TTL_SECS` | media cache lifetime in seconds (1 s to 30 days) |

The client `Authorization` header is forwarded when `UPSTREAM_KEY` is unset.

## Build

```bash
cargo build --release
PORT=8787 UPSTREAM_URL=https://inference.compute.cheap/v1/chat/completions ./target/release/delta-proxy
```
