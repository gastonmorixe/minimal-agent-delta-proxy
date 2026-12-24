# minimal-agent-delta-proxy

`minimal-agent-delta-proxy` is a speed-up and cache layer between LLM clients and LLM providers. A client sends only what is new in a turn: new messages, and each image one time. The proxy keeps the conversation and the images in a tenant-scoped cache in RAM, with an optional copy on disk. It rebuilds the full request in the wire format of the selected provider and streams the answer back in the wire format of the client. Input protocols and output protocols are separate adapters around one protocol-neutral conversation model. So a new client protocol (OpenAI Responses, Anthropic Messages, Gemini, plain OpenAI chat with server-side diffing) or a new provider is one adapter, not a new proxy.

Today it supports one pair: minimal-agent delta envelope in, OpenAI chat completions out. The adapter split is planned. See [Cache privacy and upgrades](#cache-privacy-and-upgrades) before installation.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the modules, the wire envelope and the error codes, and [`docs/HYBRID-CACHE.md`](docs/HYBRID-CACHE.md) for the cache rules.

## Quick install

macOS (Apple silicon) and Linux (x64, arm64). No sudo. The installer installs the binary to `~/.local/bin`. It does not start a service and does not make or print a key.

```sh
curl -fsSL https://github.com/gastonmorixe/minimal-agent-delta-proxy/releases/latest/download/install.sh | sh
```

For the newest nightly build:

```sh
curl -fsSL https://raw.githubusercontent.com/gastonmorixe/minimal-agent-delta-proxy/main/install.sh | sh -s -- --channel nightly
```

Options (after `sh -s --`):

| Option | Meaning |
| --- | --- |
| `--channel nightly` | The newest nightly. The default is `stable`. |
| `--version 0.2.0` | One exact release: `0.2.0`, `v0.2.0` or a nightly label. Wins over `--channel`. |
| `--prefix DIR` | Install dir. The default is `~/.local/bin`. |
| `--uninstall` | Remove `delta-proxy` and `delta-proxy.old` from the prefix. Keys and config stay. |

To read the script first: `curl -fsSLO <url>`, read `install.sh`, then `sh install.sh`.

The script checks each tarball against `SHA256SUMS` and installs nothing on a mismatch. Run it again to upgrade. The previous binary stays as `delta-proxy.old`. Exit codes: 0 ok, 1 failed, 2 bad arguments, 3 no stable release yet, 4 no release or no build for this host, 5 dir not writable. Intel macOS has no build: use `cargo install --git https://github.com/gastonmorixe/minimal-agent-delta-proxy`.

Next steps after the install:

1. Optional: to keep sessions over a restart, select the disk layer in `~/.minimal-agent/delta-proxy/config.jsonc`. It stores plaintext, so read [Cache privacy and upgrades](#cache-privacy-and-upgrades) first. The default is RAM only.
2. Make a key with `openssl rand -hex 32`. Put it in `~/.minimal-agent/delta-proxy/keys/proxy-keys.jsonc` with mode `600`:

   ```jsonc
   {
     "keys": [
       { "name": "laptop", "key": "<hex>", "enabled": true },
     ]
   }
   ```

3. Run it in the foreground: `UPSTREAM_URL=https://api.openai.com/v1 delta-proxy`. It listens on `127.0.0.1:8787`.
4. To run it as a launchd or systemd service, use [`deploy/deploy.sh`](deploy/deploy.sh). See "Run as a macOS LaunchAgent" and "Run as a Linux systemd service" below.

## Live monitor

After you install the new binary and restart the service, run `delta-proxy monitor` as the service user. For remote access, run `ssh -t user@host 'delta-proxy monitor'`. Use the same `DELTA_PROXY_HOME` as the service. The monitor reads a local Unix socket (`monitor.sock`, mode `0600`). It needs no API key and opens no HTTP route.

The view updates each second. Press Space to pause or resume, or `q` to quit. Use `delta-proxy monitor --once` for a plain text snapshot.

- **First line:** the version and commit of the running server (`-dirty`: built with uncommitted changes). If the monitor is a different build, it shows `reopen it`.
- **`restart_safe`:** `yes` means that a restart now loses no session and stops no turn. `no` comes with a reason:

  | Reason | Meaning |
  | --- | --- |
  | `ram_only` | The disk layer is off. |
  | `saving` | Some entries are not on disk yet. |
  | `active_turns` | Requests are in progress. |
  | `full` | The disk has no space for unsaved entries. |
  | `io_error`, `hung`, `missing`, `locked`, `foreign` | The disk layer has a fault. Turns continue in RAM, and the proxy tries the disk again by itself. |

- **Requests:** requests with a valid key, up to 64 live ones and the last 64 results, with the duration in milliseconds. Errors include cancellations and stream failures.
- **Cache:** state of the disk layer (`opening` until the store is open) and of the startup scan, sessions, images, RAM and disk bytes, hits, misses, evictions, expiries, file reads and writes, failures.
- **Saved:** compares decompressed delta request bytes with rebuilt upstream bytes, for finished requests that reached reconstruction. This is not network traffic after compression. Negative values mean that the envelope was larger.

Counters start again at each restart. Snapshots contain no keys, prompts or file contents.

## Endpoints

| Method and Path | Behavior |
| --- | --- |
| `GET /healthz` | Health check returning `{"ok": true}`. No key. |
| `GET /readyz` | 200 with an empty body, also when the disk layer has a fault. No key. |
| `POST /v1/chat/completions` | Plain passthrough to the resolved upstream. Needs `X-Delta-Proxy-Key`. |
| `POST /v1/delta/chat/completions` | Stateful delta envelope endpoint with SSE streaming and `delta.done` trailer. Needs `X-Delta-Proxy-Key`. |

## Home Directory

`DELTA_PROXY_HOME` (default `$HOME/.minimal-agent/delta-proxy`, a leading `~/` expands to `$HOME`) holds:

| Path | Mode | Content |
| --- | --- | --- |
| `config.jsonc` | `0600` | Optional settings: `port`, `default_upstream_url`, `upstream_key`, `max_body_mb`, `session_ttl_secs`, `media_ttl_secs`, `cache`, `media_cap_mb` (no effect), `upstream_idle_timeout_secs`, `upstream_total_timeout_secs`, `max_response_mb`, `upstream_allow_private_hosts`, `header_deny_patterns`, `tenant_headers`. |
| `keys/proxy-keys.jsonc` | `0600` | Proxy keys: `{"keys": [{"name": "laptop", "key": "<hex>", "enabled": true}]}`. Make a key with `openssl rand -hex 32`. |
| `logs/` | `0700` | The service (launchd or systemd) writes stdout and stderr here. |
| `cache/`, `cache.stores` | `0700`, `0600` | The disk layer, and the list of its stores. |
| `monitor.sock` | `0600` | The socket of the live monitor. |

Files are JSONC (comments and trailing commas are allowed). At startup the proxy makes the missing dirs (`0700`), writes a commented template for each missing file (`0600`), and sets a group or world readable `config.jsonc` or key file to `0600` with a warning. Invalid JSONC stops the startup. Precedence: env var, then `config.jsonc`, then the built-in default.

## Cache privacy and upgrades

The cache is in RAM. With the disk layer (hybrid), a copy is also on disk, so saved sessions survive a restart. Hybrid is on only when you select it, in `config.jsonc` or with `CACHE_LAYERS=ram,disk`:

```json
{"cache":{"layers":["ram","disk"]}}
```

Without `cache.layers` the cache is RAM only. A new install is also RAM only: the config template has `"layers": ["ram"]`. A `cache` value that is not an object gives a warning and RAM only. The environment of the service overrides the file. Restart the service after a change.

**The disk layer stores plaintext**: the messages of each session (prompts, replies, tool calls and results) and the images. It does not store proxy keys, provider keys or `Authorization` values. Tenants and sessions have hashed file names.

- **Where:** `$DELTA_PROXY_HOME/cache`, or `cache.disk.path` (`CACHE_DISK_PATH`). Use a dedicated directory on a local disk. Directories have mode `0700` and files `0600`. Use disk encryption, and exclude the directory from backups.
- **How long:** until `session_ttl_secs` or `media_ttl_secs` after the last use (24 h by default). An image stays as long as the longest session that uses it. A running proxy deletes expired files within about two minutes. While the proxy is stopped, nothing expires. If the proxy cannot read the directory of a tenant, the expired data there stays until the directory is readable again. The monitor then shows `scan=partial`.
- **Images:** each image is stored one time per tenant, in RAM and on disk.
- **How much:** `cache.disk.max_mib` (5120) at most, and `cache.disk.min_free_mib` (1024) stays free on the volume. RAM has its own limit, `cache.ram.max_mib` (2048). Above a limit, the proxy removes expired entries first, then the least recently used.
- **Faults:** a disk fault does not fail a turn. The worst result is one full resend.

**Restart.** With hybrid, clients continue their sessions. With RAM only, or if a file is absent, each client sends its full history once. On SIGTERM or SIGINT, the proxy refuses new requests, waits for active turns (up to 40 s on macOS, 120 s on Linux), then up to 15 s to save. So the service files allow 60 s on macOS (`ExitTimeOut`) and 150 s on Linux (`TimeoutStopSec`). Update an older service file before you use hybrid. The last log line shows what was lost. With RAM only, that line counts all sessions as unsaved.

**Turn hybrid off.** Set `["ram"]` and restart. The proxy deletes the store that it does not use any more. To be sure, stop the proxy and run `delta-proxy cache reset --confirm`.

**Roll back to v0.1.2.** That version ignores the store: it does not read, expire or delete it. If the plaintext must go, stop the proxy and run the reset **with the new binary** first. Then install v0.1.2. Clients send their full history once.

## Offline cache commands

Stop the service first. The commands refuse while the proxy runs. Run them as the service user. They use the same home as the server: `DELTA_PROXY_HOME`, or `~/.minimal-agent/delta-proxy`. If the service file sets `DELTA_PROXY_HOME` or `CACHE_*`, set the same values for the command. They also work with the disk layer off.

| Command | Effect |
| --- | --- |
| `delta-proxy cache status` | Shows for each store: path, state, check, format, number of files, bytes and pending deletions. Changes nothing. |
| `delta-proxy cache purge --tenant-stdin --confirm` | Deletes all sessions and images of one tenant. |
| `delta-proxy cache reset --confirm` | Deletes all sessions and images of all tenants. |

Exit codes: `0` done, `1` failed or not complete, `2` wrong arguments.

- `Done` means that the files are deleted and the deletion is synced to the disk. After a failure or after 60 s, the command shows what is pending. The next proxy start, purge or reset continues it.
- **A purge of one tenant also deletes, for all tenants, each store that the configuration does not use:** a former `cache.disk.path`, or the store when the disk layer is off.
- Snapshots (APFS, Time Machine) and backups are not included. This is not a secure erase of the disk blocks.
- If a directory is not a store of this version, the command deletes nothing there and tells you what to do.

Two faults in `cache.stores`, the list of stores in the proxy home, need your help:

- **The state stays `missing`, also after a reset.** This occurs if the proxy stops between recording a new store and creating its directory, and the volume of that path then changes. RAM continues to serve. Stop the proxy, remove the entry with that path and `"state": "creating"` from `cache.stores` (an empty list is `[]`), and start the proxy again.
- **The list is damaged.** A reset keeps it as `cache.stores.bad`, deletes the store at the configured path and reports a failure. Check the paths in `cache.stores.bad`, because stores there can still hold plaintext. Delete those stores, remove the file and run the reset again. Until then, each purge and reset reports a failure.

To stop the service on macOS, use `launchctl bootout user/$(id -u)/com.gaston.delta-proxy` (`kill` is not sufficient, launchd starts it again). On Linux, use `systemctl --user stop delta-proxy`.

For most clients, a tenant is one upstream URL with one client `Authorization` value. Purge reads its id from stdin: the SHA-256 of the URL, a newline and the value. Use the complete upstream URL of the setting (`UPSTREAM_URL` or `X-Delta-Upstream`), with a lowercase host and `/chat/completions`. If it has a user and password, keep them. This is also true for a client that sends a gateway header: the proxy then calls the URL without them, but the id uses the full URL. For a client that sends its key in another known auth header, press only Enter, and add the header as described below. For a client that sends no known credential, use the second recipe. In bash:

```bash
url=https://api.openai.com/v1/chat/completions
read -rsp 'Authorization value (Bearer ...): ' auth; echo
printf '%s\n%s' "$url" "$auth" | shasum -a 256 | cut -c1-64 | delta-proxy cache purge --tenant-stdin --confirm
unset auth
```

The `Authorization` value does not go into the shell history or a process argument. A URL with a password does go into the history: read it with `read -rsp` too. `Deleted files: 0` can mean a wrong URL or value. If you do not know the value, use reset.

When a request also forwards tenant-scoping headers (`api-key`, `cf-aig-authorization`, `chatgpt-account-id`, `helicone-auth`, `ocp-apim-subscription-key`, `openai-organization`, `openai-project`, `x-anthropic-organization-id`, `x-api-key`, `x-goog-api-key`, `x-litellm-api-key`, `x-org-id`, `x-portkey-api-key`, `x-xai-token-auth`, or a name in `tenant_headers`), each forwarded value is appended after `$auth` as `\n<lowercase-name>:<value>` in ascending ASCII header-name order (wire order for multi-value headers) before SHA-256 hashing. Requests with only `Authorization` hash identically to the recipe above.

**A client with no known credential.** This is a client that sends no `Authorization` and no other known auth header (see the list in [Forwarded headers](#forwarded-headers)), or sends them empty or with only the word `Bearer` or `Basic`. Examples are a client that relies on `UPSTREAM_KEY`, and one that sends its key in a header that the proxy does not know. Its tenant also has the proxy key, as the last line `\nx-delta-proxy-key:<SHA-256 of the proxy key in hex>`, after the headers above. The proxy key itself is not stored or logged. For such a client:

```bash
url=https://api.openai.com/v1/chat/completions
auth=   # or the exact value, if the client sends one, for example Bearer
read -rsp 'Proxy key: ' key; echo
id=$(printf %s "$key" | shasum -a 256 | cut -c1-64)
printf '%s\n%s\nx-delta-proxy-key:%s' "$url" "$auth" "$id" | shasum -a 256 | cut -c1-64 | delta-proxy cache purge --tenant-stdin --confirm
unset key id auth
```

Version 0.2.3 did not use the proxy key. To purge what it stored for such a client, use the first recipe and press only Enter.

### Which clients share a tenant

Clients in one tenant can continue the sessions and use the images of each other, if they know the ids.

| Clients | Tenant |
| --- | --- |
| Different `Authorization` or known auth header | Separate |
| The same known credential, different proxy keys | Shared |
| No known credential, different proxy keys | Separate |
| No known credential, the same proxy key | **Shared**, also if a header that the proxy does not know has different values |
| The same known credential, and a different value in a header that the proxy does not know | **Shared** |

If your clients send their key in a header that the proxy does not know, for example `x-my-key`, add its name to `tenant_headers`. Then clients with different values are separate in the last two rows too. Without this setting, give each client its own proxy key. That does not help in the last row. After a change of `tenant_headers`, each client that sends the header sends its full history again once.

## Environment Variables

| Name | Default | Meaning |
| --- | --- | --- |
| `DELTA_PROXY_HOME` | `$HOME/.minimal-agent/delta-proxy` | The home directory above. |
| `DELTA_PROXY_KEY` | none | Comma-separated proxy keys, added to the keys of `keys/proxy-keys.jsonc`. With no enabled key, both `POST` endpoints give 401. |
| `PORT` | `8787` | Listen port on `127.0.0.1`. |
| `UPSTREAM_URL` | none (no built-in default) | Default upstream when a request has no `X-Delta-Upstream`. A base URL gets `/chat/completions` appended. With no default, a request without `X-Delta-Upstream` gets 400 `bad_upstream`. For a user, a password or a key in this URL, see "Gateway headers". |
| `UPSTREAM_KEY` | none | Upstream bearer token (empty is treated as unset). Used only when the client sends no `Authorization`, no primary auth header (`api-key`, `ocp-apim-subscription-key`, `x-api-key`, `x-goog-api-key`, `x-litellm-api-key`, `x-xai-token-auth`), no gateway header (`cf-aig-*`, `helicone-*`, `x-headroom-*`, `x-portkey-*`), and no `X-Delta-Upstream`. See "Gateway headers". |
| `MAX_BODY_MB` | `90` | Decompressed request body cap in MiB (after gzip decompression). It must fit a full resend of the longest session: a client can resend the complete history. The log has a warning when a session is above 75 % of it. |
| `SESSION_TTL_SECS` | `86400` | Session lifetime in seconds after the last use, and the maximum for `x-delta-session-ttl`. A session with an active turn does not expire. |
| `MEDIA_TTL_SECS` | `86400` | Image lifetime in seconds after the last use, and the maximum for `x-delta-media-ttl`. An image in a session stays at least as long as that session. |
| `CACHE_LAYERS` | `ram` | `ram` or `ram,disk`. Config: `cache.layers`. |
| `CACHE_RAM_MAX_MIB` | `2048` | Limit for all sessions and images in RAM. Config: `cache.ram.max_mib`. |
| `CACHE_DISK_PATH` | `cache` | Directory of the disk layer, absolute or relative to the home. Config: `cache.disk.path`. |
| `CACHE_DISK_MAX_MIB` | `5120` | Limit for the disk layer. Config: `cache.disk.max_mib`. |
| `CACHE_DISK_MIN_FREE_MIB` | `1024` | Space that stays free on the volume. Config: `cache.disk.min_free_mib`. |
| `MEDIA_CAP_MB` | unset | No effect since 0.2.0. Use `CACHE_RAM_MAX_MIB`. |
| `UPSTREAM_IDLE_TIMEOUT_SECS` | `300` | Longest wait for the next upstream bytes (headers or a body chunk). 300 s leaves room for a reasoning model that sends nothing before its first token. See "Upstream limits" for the result. |
| `UPSTREAM_TOTAL_TIMEOUT_SECS` | `900` | Longest time for one upstream request, from connect to the last byte, on the delta and the passthrough route. |
| `MAX_RESPONSE_MB` | `64` | Cap on the bytes of one upstream reply on the delta route. Over the cap: SSE error event `upstream_too_large`, no commit. |
| `UPSTREAM_ALLOW_PRIVATE_HOSTS` | empty | Comma list of exact hosts (`host` matches every port, `host:port` one port) that may be on a loopback, private, link-local or other blocked address (self-host). Every other host keeps the guard. See "Upstream address guard". The old `UPSTREAM_ALLOW_PRIVATE` refuses to start. |
| `HEADER_DENY_PATTERNS` | empty | Extra regex deny list for forwarded client header names (full-name match, ASCII case-insensitive). Accepts a JSON array (`["x-a-[0-9]{1,3}", "x-b-.*"]`), newline list, or `;` list. Config: `header_deny_patterns`. Invalid syntax or limits refuse to start. |
| `TENANT_HEADERS` | empty | Names of more credential headers of your clients, for example `x-my-key`. These are exact names, not patterns. Clients with different values get separate tenants, and the values are redacted from upstream errors. Same list forms as `HEADER_DENY_PATTERNS`. Config: `tenant_headers`. A name that is not valid, or a header that the proxy does not forward, refuses to start. |

## Headers

| Header | Direction | Default / Rule | Meaning |
| --- | --- | --- | --- |
| `X-Delta-Proxy-Key` | Request | Required on both `POST` endpoints | A proxy key. A missing, duplicate, or wrong key gets 401 `unauthorized`. Never forwarded. |
| `X-Delta-Upstream` | Request | `UPSTREAM_URL` | Upstream for this request, `http` or `https` only. A base URL (`https://api.openai.com/v1`) gets `/chat/completions` appended. Invalid, duplicate, absent with no default, or on a blocked address: 400 `bad_upstream`. Never forwarded. |
| `Authorization` | Request | Optional | Forwarded to upstream unchanged (single header only; duplicates get 400 `bad_headers`). With no client `Authorization`, no primary auth header, no gateway header, and no `X-Delta-Upstream`, the proxy sends `UPSTREAM_KEY`. |
| `Content-Encoding` | Request | Optional (`gzip`) | Gzip-encoded bodies decompress automatically before body limit checks. Never forwarded. |
| `x-delta-session-ttl` | Request | `SESSION_TTL_SECS` | Idle lifetime in seconds of the session of this request only, clamped to 60 s .. `SESSION_TTL_SECS`. It never changes the lifetime of another session. Never forwarded. |
| `x-delta-media-ttl` | Request | `MEDIA_TTL_SECS` | Lifetime in seconds of the images in this request and its session, clamped to 60 s .. `MEDIA_TTL_SECS`. It can extend the lifetime of an image but not shorten it. Never forwarded. |
| Other client headers | Request | Forwarded via 3-layer deny list | Client headers such as `User-Agent`, `x-opencode-*`, `x-org-id`, `http-referer`, `x-title`, `x-api-key`, `api-key`, `x-goog-api-key`, and `x-xai-token-auth` are forwarded in exact multi-value order. See "Forwarded headers" below for the deny list and the limits. After filtering, the proxy forces `Content-Type: application/json` and `Accept-Encoding: identity`. A header over a limit gets 400 `bad_headers`. So does a `Connection` header with an invalid token, or one that names `Authorization`, an auth or tenant header (such as `x-api-key`, `x-org-id` or a name in `tenant_headers`), `x-delta-*`, `x-proxy-*`, `Host`, `Content-Length` or `Content-Type`. |
| `x-delta-proxy` | Response | `1` | Added to streaming responses from passthrough and delta routes. |

### Forwarded headers

The proxy forwards each client header, except these:

| Layer | Not forwarded |
| --- | --- |
| Safety (always) | `connection` and each header that it names, `keep-alive`, `proxy-connection`, `proxy-authenticate`, `proxy-authorization`, `proxy-authentication-info`, `te`, `trailer`, `transfer-encoding`, `upgrade`, `close`, `host`, `content-length`, `expect`, `content-encoding`, `accept-encoding`, `content-type`, HTTP/2 pseudo-headers (`:*`), `x-delta-*`, `x-proxy-*` |
| Privacy (always) | `forwarded`, `via`, `x-forwarded-*`, `x-real-ip`, `x-client-ip`, `true-client-ip`, `fastly-client-ip`, `cf-*` except `cf-aig-*`, `cdn-*`, `tailscale-*`, `x-envoy-*`, `cookie`, `origin`, `referer`, `sec-fetch-*`, `sec-ch-ua*` |
| Yours | Each name that a pattern in `header_deny_patterns` matches. A pattern cannot stop `Authorization`. |

`cf-aig-*` headers are for [Cloudflare AI Gateway](https://developers.cloudflare.com/ai-gateway/glossary/). The client sets them, so the proxy forwards them.

> **Warning:** `cf-aig-*` and the credential headers of a vendor, such as `x-api-key` or `x-goog-api-key`, go to the upstream of the request. When the client sends no `X-Delta-Upstream`, that is the **default** upstream, also if the key belongs to another provider. The proxy does not check that a key and an upstream belong together.

A request over one of these limits gets 400 `bad_headers`:

| Limit | Value |
| --- | ---: |
| Value of an auth header | 32 KiB (32,768 bytes) |
| Value of any other forwarded header | 8 KiB (8,192 bytes) |
| Number of forwarded headers | 64 |
| Names and values of all forwarded headers | 64 KiB (65,536 bytes) |
| Names in `Connection` | 64 |

- The auth headers are `Authorization`, `api-key`, `cf-aig-authorization`, `helicone-auth`, `ocp-apim-subscription-key`, `x-api-key`, `x-goog-api-key`, `x-litellm-api-key`, `x-portkey-api-key` and `x-xai-token-auth`.
- The values of the auth headers are redacted from upstream error messages. So are the values of `tenant_headers`, and of each forwarded header with `auth`, `credential`, `key`, `password`, `secret` or `token` in its name. A value shorter than 8 bytes is not redacted. If your credential header has another name, add it to `tenant_headers`. The plain route does not change a reply with a 2xx status, so an error inside such a reply is not redacted there.
- `Authorization` and the headers that are not forwarded do not count in the number and in the total.
- The HTTP server has its own, higher limits for all headers of a request: 100 headers and about 400 KiB. Above them it replies 431.
- A value that is not ASCII, for example `X-Title: Café`, is forwarded byte for byte. An auth header, `Connection` or `X-Delta-Upstream` with such a value gets 400.

### Gateway headers

A gateway can take the target host from a client header, for example [`Helicone-Target-Url`](https://docs.helicone.ai/helicone-headers/header-directory), [`x-portkey-custom-host`](https://portkey.ai/docs/product/ai-gateway/custom-hosts) or [`x-headroom-base-url`](https://docs.headroomlabs.ai/docs/configuration). It then sends `Authorization` to that host. So the proxy does not add `UPSTREAM_KEY` when the client sends a header that starts with `cf-aig-`, `helicone-`, `x-headroom-` or `x-portkey-`.

- This includes the gateway keys, such as `helicone-auth`.
- The proxy still forwards the headers.
- It also counts a header that `Connection` or `header_deny_patterns` removes, and a header with an empty value.
- The same rule applies to a user and password in `UPSTREAM_URL`, which normally go out as `Authorization: Basic`. The proxy removes them for such a request. It does not change a URL in `X-Delta-Upstream`.

**To use a gateway, send the provider key in `Authorization`, next to the gateway headers.** Without it, the request goes out with no provider key, and the upstream usually answers 401.

> **Warning:** The proxy knows only these four prefixes. If your default upstream is another gateway that lets a client select the host, do not set `UPSTREAM_KEY` or a user and password in `UPSTREAM_URL`, or stop its headers with `header_deny_patterns`. The proxy also does not check the request body for such a setting.

> **Warning:** Do not put a key in the query of `UPSTREAM_URL` (`?api_key=...`) if the default upstream is a gateway. The proxy always sends the query, also with a gateway header, and a gateway can copy it to the host that the client selects. [Helicone does this](https://raw.githubusercontent.com/Helicone/helicone/main/worker/src/lib/clients/ProviderClient.ts) (`buildTargetUrl`).

## Upstream address guard

The proxy works with any provider endpoint and credential, so it has no host allowlist. It blocks by address class instead. A DNS resolver inside the HTTP client refuses a host name when any of its addresses is loopback, private (RFC 1918), link-local (with `169.254.169.254`), CGNAT `100.64.0.0/10`, unspecified, multicast, broadcast or reserved, unique-local `fc00::/7`, IPv6 link-local or site-local, or an IPv4 form of one of these inside IPv6. The HTTP client connects only to the checked addresses. An IP literal host (`http://10.0.0.1/v1`) is checked before the request. Both cases get 400 `bad_upstream` with a generic message. The proxy does not follow redirects and ignores `HTTP_PROXY`. The guard also blocks benchmarking `198.18.0.0/15`, `192.0.0.0/24`, the TEST-NETs, Teredo `2001::/32`, NAT64 local use `64:ff9b:1::/48`, SIIT `::ffff:0:0/96`, `2001:db8::/32`, `100::/64`, and a 6to4 `2002::/16` address with a blocked IPv4 inside. To allow a model server on the LAN, list its exact host (or host:port) in `upstream_allow_private_hosts` (or `UPSTREAM_ALLOW_PRIVATE_HOSTS=llm.lan,192.168.1.20:8000`). Only a listed host may resolve to a blocked address. Every other host keeps the guard. The old `upstream_allow_private` key and `UPSTREAM_ALLOW_PRIVATE` env var were removed: the proxy refuses to start with either set. Accepted risk: a key holder can tell a name that resolves to a blocked address (400 `bad_upstream`) from a dead public name (502 `upstream_unreachable`).

## Upstream limits

| Limit | Value | When over |
| --- | --- | --- |
| Tool calls in one assistant message (`tool_calls[].index`) | 128 | SSE error event `upstream_error`, no commit |
| One upstream SSE line, or one event with JSON over more than one `data:` line | 1 MiB | SSE error event `upstream_too_large`, no commit |
| One upstream reply (delta route) | `MAX_RESPONSE_MB` | SSE error event `upstream_too_large`, no commit |
| Idle time between upstream bytes | `UPSTREAM_IDLE_TIMEOUT_SECS` (300 s) | `upstream_timeout`, no commit |
| One upstream request | `UPSTREAM_TOTAL_TIMEOUT_SECS` (900 s) | `upstream_timeout`, no commit |
| Non-2xx upstream body read | 64 KiB, 5 s | the rest is dropped, fixed `upstream_error` JSON |

`upstream_timeout` is a 504 before the reply headers, and an SSE error event after them. The passthrough route has no SSE error events: there the stream breaks.

A delta reply is complete when the upstream sent `data: [DONE]` or a `finish_reason`. An upstream error event or an event with cut JSON before that, or a stream that ends without one of these, fails the turn with `upstream_error`. After that point, a limit, a timeout or an error event only ends the stream, and the turn is committed.

A delta stream that fails sends one `data: {"error": {"code": "...", "message": "upstream stream failed"}}` event, then ends with a transport error and no `delta.done`. If the provider sent an error event, `error` can also have `provider_code`, `provider_type` and `type`, so that the client can stop on a billing error. See "Errors" in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). The session keeps its last committed turn, and the client can retry at once.

A second request for a session with an active turn waits up to 10 s. Then the proxy serves it from the last committed turn, but does not store the result: `delta.done` has `prefix_len` 0, and the client sends its full history on the next turn.

## Build and Run

```bash
bun run check   # cargo fmt --check, cargo clippy -D warnings, cargo test, then the install.sh test (CI runs the same steps)
bun run fmt     # cargo fmt
cargo build --release
DELTA_PROXY_KEY="$(openssl rand -hex 32)" UPSTREAM_URL=https://api.openai.com/v1 ./target/release/delta-proxy
```

## Releases

The workflow [`.github/workflows/release.yml`](.github/workflows/release.yml) builds and publishes the releases.

Tags:

1. Stable: `v<x.y.z>`. Push the tag to release. The tag must equal `v` plus the `Cargo.toml` version, else the job fails. A stable release is marked latest.
2. Nightly: `v<x.y.z>-nightly.<YYYYMMDDTHHMMSSZ>` (UTC). The workflow makes the tag. A nightly is a pre-release. The newest 7 nightlies stay. Older ones lose the release and the tag.

Assets of each release:

1. `delta-proxy-<label>-<target>.tar.gz`. The label is the tag without the `v`. Each tarball holds `delta-proxy` and `README.md`.
2. `SHA256SUMS` for every tarball. Check with `sha256sum -c SHA256SUMS`.
3. `build-info.json` with the tag, version, channel, git sha, build date, rustc and targets.
4. `install.sh`, the installer of "Quick install", fixed for that release. `SHA256SUMS` does not cover it.

Targets: `darwin-arm64`, `linux-x64` and `linux-arm64`. The Linux binaries are static (musl). Each tarball has a build provenance attestation. Check one with `gh attestation verify <file> -R <owner>/<repo>`.

Start a nightly:

```bash
gh workflow run release.yml -f channel=nightly --ref main
```

Show the build of a binary:

```bash
delta-proxy --version          # also -V or `delta-proxy version`
delta-proxy version --json
```

The line is `delta-proxy <label> (<short sha> <date> <target> <channel>)`. A local `cargo build` shows the channel `dev`.

## Run as a macOS LaunchAgent

Use launchd to run the proxy, not `nohup`. Then launchd starts it again when it exits or crashes. The template is [`deploy/com.gaston.delta-proxy.plist`](deploy/com.gaston.delta-proxy.plist).

To deploy to a macOS host over SSH, use [`deploy/deploy.sh`](deploy/deploy.sh). It fetches and checks out the ref on the host, builds, renders the plist, stops the agent in `user/<uid>`, waits up to 160 s for the old process, starts the agent, waits for `/healthz`, and prints the sha, version and priority. Run it again with the same ref for the same result.

```bash
deploy/deploy.sh <ssh-host> main   # or a tag or a sha
```

The host checkout is `~/Projects/delta-proxy` (set `DELTA_PROXY_DEPLOY_DIR`, relative to the remote home, to change it). The script clones the repo there when the dir is absent, makes the `logs/` dir, and stops when the checkout has tracked changes. If the build, the start or the health check fails, the script puts the previous binary and service file back and starts them, on macOS and on Linux. The steps below do the same by hand, without the rollback.

The template has two placeholders: `DELTA_PROXY_DIR` (the checkout with the built binary) and `__HOME__` (the home dir of the user, for the log path under `logs/`). Render both with `sed`. The log path assumes the default `DELTA_PROXY_HOME`. Start the proxy one time by hand first, so that it makes the `logs/` dir.

```bash
dir="$PWD"   # the delta-proxy checkout, with target/release/delta-proxy built
plist="$HOME/Library/LaunchAgents/com.gaston.delta-proxy.plist"
sed -e "s|DELTA_PROXY_DIR|$dir|g" -e "s|__HOME__|$HOME|g" deploy/com.gaston.delta-proxy.plist > "$plist"
plutil -lint "$plist"
launchctl bootstrap user/$(id -u) "$plist"
launchctl print user/$(id -u)/com.gaston.delta-proxy | grep -E 'state|pid|runs'
curl -s http://127.0.0.1:8787/healthz
```

| Key | Value | Why |
| --- | --- | --- |
| `KeepAlive` | `true` | launchd starts the proxy again after it exits, also after `kill -9`. |
| `ExitTimeOut` | `60` | The proxy finishes its active turns (40 s) and saves (15 s). The launchd default stops it after 20 s. macOS 27 changes a larger value to 60. |
| `LimitLoadToSessionType` | `Aqua`, `Background` | A Mac with no GUI login (a headless server, SSH only) has only the `Background` session. Without this key, `launchctl bootstrap user/<uid>` fails with `5: Input/output error`. |
| `ProcessType` | `Interactive` | Without it, launchd runs the job at scheduler priority 20. With it, the priority is 31, the same as a process started from a shell. |
| `Umask` | `63` (octal `077`) | launchd makes the log file with this umask, so the log is `0600`. `deploy.sh` also runs `chmod 600` on an older log. |

1. To restart after a new build (active turns finish first): `launchctl kickstart -k user/$(id -u)/com.gaston.delta-proxy`.
2. To change the plist: `launchctl bootout user/$(id -u)/com.gaston.delta-proxy`, wait until `launchctl print` does not find the service (up to 60 s, or 150 s for an older service on an older macOS), edit, then `launchctl bootstrap` again. To change the binary path, set the complete `ProgramArguments` array: `plutil -replace ProgramArguments.0` inserts an element and keeps the old one.
3. To check the priority: `ps -o pid,nice,pri,command -p $(pgrep -f target/release/delta-proxy)`. Expect `NI 0` and `PRI 31`.
4. Stop a manual `nohup` copy before the bootstrap. Two copies cannot both listen on the port.

A LaunchAgent runs only while the `user/<uid>` launchd domain is up. A GUI login or an SSH session starts it. For a start at boot with no login, use a LaunchDaemon in `/Library/LaunchDaemons` with a `UserName` key.

## Run as a Linux systemd service

Use systemd to run the proxy on Linux. The template is [`deploy/delta-proxy.service`](deploy/delta-proxy.service). It has the same env as the plist, `Restart=always` with `RestartSec=2`, `TimeoutStopSec=150` (time to finish active turns and save), `UMask=0077` (so the log is `0600`) and `NoNewPrivileges=yes`.

The template has four placeholders:

1. `DELTA_PROXY_DIR`: the checkout with `target/release/delta-proxy` built.
2. `__HOME__`: the home dir of the user that runs the proxy. The unit sets `HOME` to it, and the log path uses it.
3. `__USER_LINE__`: `User=<name>` in system scope, an empty line in user scope.
4. `__WANTED_BY__`: `default.target` in user scope, `multi-user.target` in system scope.

There are two scopes:

1. User scope (the default): the unit is in `~/.config/systemd/user/` and runs in the user manager of your account. It needs no root.
2. System scope: the unit is in `/etc/systemd/system/` with `User=<name>`. It needs root to install.

A user manager runs only while the user has a session, unless linger is on. With linger off, the service stops at logout and does not start at boot. Turn linger on one time, as root:

```bash
sudo loginctl enable-linger "$USER"
loginctl show-user "$USER" -p Linger --value   # expect yes
```

Install the user unit by hand. Comment lines in the template keep the placeholder names, so the `sed` expressions skip lines that start with `#`. Start the proxy one time by hand first, so that it makes the `logs/` dir.

```bash
dir="$PWD"   # the delta-proxy checkout, with target/release/delta-proxy built
unit="$HOME/.config/systemd/user/delta-proxy.service"
mkdir -p "$(dirname "$unit")"
sed -e "/^#/!s|DELTA_PROXY_DIR|$dir|g" -e "/^#/!s|__HOME__|$HOME|g" \
  -e "/^#/!s|__USER_LINE__||g" -e "/^#/!s|__WANTED_BY__|default.target|g" \
  deploy/delta-proxy.service > "$unit"
systemd-analyze --user verify "$unit"
systemctl --user daemon-reload
systemctl --user enable --now delta-proxy.service
systemctl --user status delta-proxy.service
curl -s http://127.0.0.1:8787/healthz
```

1. To restart after a new build: `systemctl --user restart delta-proxy`.
2. To change the unit: edit the file, then `systemctl --user daemon-reload` and restart.
3. The log is `~/.minimal-agent/delta-proxy/logs/delta-proxy.log`, the same path as on macOS. `journalctl --user -u delta-proxy` shows only the start and stop lines of systemd.
4. Over SSH, `systemctl --user` can fail with no user bus. Then set `XDG_RUNTIME_DIR=/run/user/$(id -u)` first.

[`deploy/deploy.sh`](deploy/deploy.sh) also deploys to a Linux host. It detects the OS with `uname -s`. On Linux it builds, renders the unit, runs `systemd-analyze verify` (a failure is only a warning), reloads, enables and restarts the service, waits for `/healthz`, and prints the sha, version, scope, pid and priority. In user scope it prints a warning when linger is off. It never runs `sudo` in user scope. On both OSes it sets the proxy home, `keys/` and `logs/` to `0700` and each file under `keys/` to `0600` when a mode is wider, and prints each fix.

```bash
deploy/deploy.sh <ssh-host> main                          # user scope
DELTA_PROXY_SCOPE=system deploy/deploy.sh <ssh-host> main # system scope
```

System scope needs passwordless `sudo` on the host (`sudo -n true` must pass). The script installs the unit with `sudo install -m 0644` and sets `User=` to the SSH user. System scope is Linux only for now.

## Use with the CLI

The CLI reaches this proxy through the `generic-endpoint` provider plugin and the `openai-chat-delta` wire surface. The `--proxy-speedup-endpoint`, `--proxy-speedup-key` and `--proxy-speedup-surface` flags set the endpoint, the key and the surface. See the [CLI README](https://github.com/gastonmorixe/minimal-agent-cli/blob/main/README.md#delta-proxy) for the flags and their env vars, and the [ma-llm-generic-endpoint-plugin README](https://github.com/gastonmorixe/minimal-agent-plugins/blob/main/ma-llm-generic-endpoint-plugin/README.md) for the plugin and the delta surface.

## License

Copyright (c) 2025-2026 Gaston Morixe. All rights reserved.

This software is proprietary and confidential. No license is granted to use,
copy, modify, merge, publish, distribute, sublicense, or sell copies of the
software except as expressly authorized in writing by the copyright holder.
