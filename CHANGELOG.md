# Changelog

Notable changes to `delta-proxy`. Versions follow semver.

## 0.3.1 - 2026-12-25

### Fixed

- A provider that keeps its connection open after `data: [DONE]` no longer holds back the end of the turn. The proxy waits 100 ms for the provider to close, then it saves the turn and sends `delta.done`. Before, it waited until the connection closed, so the client stopped waiting and could not use the new turn as its prefix.
- After a complete reply, a `data:` line that the proxy stores is now always sent to the client. Before, if the connection failed after such a line and before the blank line of its event, the stored text had more than the client got.
- `delta-proxy monitor` always shows the cache lines after a start. Before, if the cache was busy at the first request of the monitor, that report had no `restart_safe` and no `disk=` value. Now it shows the state at the start: `disk=opening`, or `disk=off` with RAM only.

### Known limits

- A provider that sends a `finish_reason` but no `[DONE]`, and keeps its connection open, still holds back `delta.done` until the connection closes or a timeout ends it.
- A `usage` that comes more than 100 ms after `[DONE]` is lost.

## 0.3.0 - 2026-12-24

### Added

- The proxy forwards the client headers to the upstream, on the delta and the passthrough route. Before, only `Authorization` went upstream. So `User-Agent`, `x-api-key`, `x-org-id`, `x-opencode-*`, `http-referer` and `x-title` now arrive, and a header with more than one value keeps its order. A value that is not ASCII is forwarded byte for byte.
- Some headers are never forwarded: hop-by-hop and framing headers, each header that `Connection` names, `x-delta-*`, `x-proxy-*`, `cookie`, `origin`, `referer`, and the headers of proxies and browsers (`cf-*`, `cdn-*`, `tailscale-*`, `x-forwarded-*`, `via`, `sec-fetch-*`, `sec-ch-ua*` and others). The `cf-aig-*` headers of Cloudflare AI Gateway are forwarded. The README has the full list.
- `header_deny_patterns` (`HEADER_DENY_PATTERNS`): regular expressions for more header names that the proxy must not forward. A pattern must match the full name, and case is ignored. An invalid pattern refuses to start.
- `tenant_headers` (`TENANT_HEADERS`): names of more credential headers of your clients, for example `x-my-key`. Clients with different values cannot share a session or an image, and the values are redacted from upstream errors.
- 400 `bad_headers`: a second `Authorization`, a `Connection` header that is invalid or names a protected header, an auth header that is not ASCII, or a header over a limit. The limits are 32 KiB for the value of an auth header, 8 KiB for any other value, 64 forwarded headers, and 64 KiB for all of them. `Authorization` does not count in the last two.
- The SSE error event of a delta stream has `provider_code`, `provider_type` and `type` when the provider sent an error event with a usable code or type. Before, the client saw only `upstream_error`, so it could retry a billing error with no limit. `code` and `message` did not change.

### Changed

- The tenant id also covers `api-key`, `cf-aig-authorization`, `chatgpt-account-id`, `helicone-auth`, `ocp-apim-subscription-key`, `openai-organization`, `openai-project`, `x-anthropic-organization-id`, `x-api-key`, `x-goog-api-key`, `x-litellm-api-key`, `x-org-id`, `x-portkey-api-key` and `x-xai-token-auth`, when they are forwarded. Two clients with different values cannot share a session or an image.
- When a request has no known credential, the tenant id also covers the proxy key, as a SHA-256 digest. So two clients with different proxy keys that send their own key in a header that the proxy does not know, such as `x-my-key`, cannot share a session or an image. The known credentials are `Authorization` and the auth headers in the README. An empty value, or only the word `Bearer` or `Basic`, is not a credential.
- `UPSTREAM_KEY` is not used when the client sends `api-key`, `ocp-apim-subscription-key`, `x-api-key`, `x-goog-api-key`, `x-litellm-api-key` or `x-xai-token-auth`.
- `UPSTREAM_KEY` is also not used when the client sends a gateway header: any name that starts with `cf-aig-`, `helicone-`, `x-headroom-` or `x-portkey-`. Such a header can tell the gateway to send the key to another host. For the same reason, the proxy then removes a user and password from `UPSTREAM_URL`. The tenant id does not change. The headers are still forwarded.
- The proxy always sends `Accept-Encoding: identity` to the upstream.
- A request with two `X-Delta-Proxy-Key` headers gets 401, and one with two `X-Delta-Upstream` headers gets 400 `bad_upstream`. Before, the first value was used.
- The delta route forwards an SSE line only when it is complete. A `data:` line with cut JSON waits for the end of its event. An event with cut JSON fails the turn with `upstream_error`, or only ends the stream if the reply is already complete.

### Security

- The message of an upstream error is redacted before it is cut to 1 KiB. Before, the start of a key at the cut could stay in the message.
- The redaction also covers `Basic` credentials, a scheme in any case (`bearer`), the other auth headers, `tenant_headers`, each forwarded header with `auth`, `credential`, `key`, `password`, `secret` or `token` in its name, and the user, password and query values of the upstream URL. An error code that contains a credential, or 8 or more bytes of one, or that does not look like an error code, becomes `upstream_error`. Five public codes, such as `insufficient_quota`, always pass. Values shorter than 8 bytes are not redacted. With a gateway header, the user and password of `UPSTREAM_URL` are not redacted: see "Known limits" below.
- An SSE error event that arrived in more than one part could reach the client in part, with the message of the provider and no redaction. The proxy now holds an incomplete line back. It also finds an error event with its JSON over more than one `data:` line, and does not forward an error event that the end of the body cuts. The exceptions are in "Known limits" below.

### Known limits

In these cases, a client with a valid proxy key can see a secret that the provider repeats. It is not known if a real provider sends these forms.

1. The request has a gateway header, and `UPSTREAM_URL` has a user and password. The proxy does not send them, and it does not redact them if the upstream prints them in an error.
2. A `data:` line that is plain text, for example `data: bad key <key>`, goes to the client at its newline, also if the turn then fails.
3. After a complete reply, the end of the body cuts an error event in a number, directly after `-`, `.` or `e`. The client gets the cut line.
4. The JSON of an error event is complete, but the proxy cannot read it: half an emoji (`\ud83d`), a number such as `1e999`, or 200 levels of arrays. The client gets the event, and with `[DONE]` after it the turn is stored. The proxy also does not find an error object inside an array.
5. The plain route does not change a reply with a 2xx status. An error inside such a reply is not redacted.
6. A credential is in a header whose name does not look like one, for example `x-user`. Add the name to `tenant_headers`.

Two clients can also share sessions and images in these cases. The setting `tenant_headers` separates them:

1. They have the same proxy key and no known credential, and differ only in a header that the proxy does not know.
2. They have the same known credential, and differ only in a header that the proxy does not know. Different proxy keys do not separate them.

### Upgrade notes

- With the minimal-agent CLI, upgrade the proxy first, then the CLI. For a rollback, do the CLI first, then the proxy. The previous CLI (`63b4f1c`) with this proxy had no regression in the tested cases. A newer CLI that sends a native provider (`--provider`) through proxy 0.2.3 or older works only if the provider needs just `Authorization: Bearer`. Other providers fail with 400 or 401, for example `opencode-go` with `MissingSessionID`. The tests used local processes and a fake upstream, not a deployed proxy or a real provider.
- No config change is necessary. For a client that sends only `Authorization`, the tenant id is the same, and its sessions on disk stay valid.
- A client that already sends one of the tenant headers above gets a new tenant id. Each of its open sessions gets 409 `session_unknown` and sends its full history again once.
- A client that sends no known credential also gets a new tenant id, with the same cost. This includes each client that relies on `UPSTREAM_KEY`. After that, a change of its proxy key costs one more full resend. The old files stay on disk until they expire. The README has the new purge recipe.
- A client that sends gateway headers and relies on `UPSTREAM_KEY` must now send the provider key itself, in `Authorization`. Without it, the upstream usually answers 401.
- With a user and password in `UPSTREAM_URL`, a client that sends gateway headers and no `Authorization` no longer sends these credentials. An upstream that needs them answers 401.
- A provider that sends invalid SSE can now fail a turn that completed in 0.2.3. This applies to a raw newline inside a JSON string, and to JSON over more than one line with `data:` only on the first line. If such an event comes before the reply is complete, the turn fails with `upstream_error` and is not stored. In 0.2.3 the turn completed, but the text of that event was not in the stored reply. A retry fails again if the provider sends the same form.
- **Existing clients send more to the provider, with no change in the client.** Version 0.2.3 sends only `Authorization` and `Content-Type` to the provider. With this version, the headers that a client already sends, and that the proxy dropped before, go to the provider: the real `User-Agent`, and also keys such as `x-api-key`. They go to the default upstream when the client sends no `X-Delta-Upstream`. To stop a header, add it to `header_deny_patterns`.

## 0.2.3 - 2026-12-24

### Changed

- The image touches of a session save use `utimensat` on an open tenant directory descriptor (todo 013). 500 image touches take 5.6 ms at the median instead of 13.1 ms on this Mac (release build). The S6 checks are the same: the tenant path is still `lstat`ed on each touch and must be the same real directory of this user as the descriptor, the file is `fstatat`ed with no symlink, the owner and one link are checked, and a wrong mode is repaired.
- A session save hashes only the new texts (todo 006). The file format version is now 2: the payload is the texts, then the JSON index, then its length. A version 1 file is a clean miss (S4). See the upgrade notes. In a local benchmark, before the faster image touches above, the p95 of a save was 6 to 12 ms for 20 MB of text and 12 to 15 ms for 500 images. The target is 20 ms.

### Upgrade notes

- The version of the session and image files is now 2. Files that v0.2.2 wrote are version 1: the proxy does not read them, and its scan at the start deletes them, sessions and images. On its first request after the upgrade, each open session gets 409 `session_unknown` and sends its full history again once, with its images. No reply is lost, and the next turns are deltas again.
- `delta-proxy cache status` still shows `format=1`. That is the format of the store directory, which did not change.
- A rollback to v0.2.2 is safe and has the same cost: v0.2.2 does not read the version 2 files, and each session sends its full history again once.
- With RAM only, nothing changes: each restart costs one full resend, as before.

## 0.2.2 - 2026-12-23

### Fixed

- A stop on macOS saves the cache before launchd ends the process. macOS 27 changes an `ExitTimeOut` above 60 s to 60 s, but the proxy waited up to 120 s for active turns before the save. So launchd could kill it first, and unsaved sessions were lost. On macOS, the proxy now waits up to 40 s for active turns, then up to 15 s to save. The plist has `ExitTimeOut` 60. Linux keeps 120 s, 15 s and `TimeoutStopSec=150`.

### Upgrade notes

- An older plist with `ExitTimeOut` 150 also works, because launchd on macOS 27 changes it to 60. `deploy.sh` installs the new plist.
- On macOS, a turn that needs more than 40 s after the stop signal is now cut. The client must send it again.

## 0.2.1 - 2026-12-23

### Security

- `ratatui` 0.30 replaces the version that used `lru` 0.12.5 (GHSA-rhfx-m35p-ff5j). Only the monitor view used `lru`, and it did not call the affected function.

## 0.2.0 - 2026-12-23

### Added

- Hybrid cache: with `"cache": {"layers": ["ram", "disk"]}` or `CACHE_LAYERS=ram,disk`, sessions and images are also on disk and survive a restart. It is on only when the settings select it, also on a new install.
- The disk layer stores plaintext: prompts, replies, tool calls and images. It does not store keys or `Authorization` values. Files have mode `0600`. They stay until `session_ttl_secs` or `media_ttl_secs` after the last use (24 h by default), and a running proxy deletes them within about two minutes after that. While the proxy is stopped, nothing expires.
- Limits: `cache.ram.max_mib` (2048), `cache.disk.max_mib` (5120) and `cache.disk.min_free_mib` (1024). Each has an environment variable.
- `delta-proxy cache status`, `cache purge` (one tenant) and `cache reset` (all tenants), for a stopped proxy.
- `delta.done` has `cache_durable`: `true` means that the session and its images survive a proxy crash or restart.
- `GET /readyz`.
- The monitor shows the version and commit of the running server, and `restart_safe` with a reason. `disk=opening` means that the store is not open yet. It tells you when the monitor itself is a different build.

### Changed

- A cache fault never fails a turn. A full, slow, damaged or absent disk costs at most one full resend, and the proxy tries the disk again by itself.
- 409 `turn_in_flight` is removed. A second request for a busy session waits up to 10 s. Then the proxy serves it from the last committed turn and does not store the result.
- Each image is stored one time per tenant, not one time in each session that uses it.
- The prefix hash covers all fields of an image part, also the media type and `detail`. Before, it covered only the image bytes. An `image_ref` can carry `media_type`.
- A delta envelope with a field of a wrong type gets 400 `bad_envelope` (before: 422). The proxy does not check the content type of a delta request any more (before: 415).
- SIGTERM and SIGINT: the proxy refuses new requests, waits up to 120 s for active turns, then up to 15 s to save. The service files allow 150 s.
- `deploy.sh` waits for the old process. If the build, the start or the health check fails, it restores the previous binary and service file.
- `media_cap_mb` (`MEDIA_CAP_MB`) has no effect. `cache.ram.max_mib` limits all sessions and images in RAM.

### Fixed

- Numbers in stored messages keep their exact value when the proxy sends them again.
- After a complete reply, a transport error or an error event from the upstream does not fail the turn.

### Upgrade notes

- No `cache.layers` in the config means RAM only, as before. To use the disk layer, add the key and restart. Read "Cache privacy and upgrades" in the README first.
- Each client does one full resend after the upgrade restart, because v0.1.2 has its sessions only in RAM.
- Update an older service file, so that a stop has 150 s. `deploy.sh` does this.
- To go back to v0.1.2: it ignores the disk store and does not delete it. If the plaintext must go, stop the proxy and run `delta-proxy cache reset --confirm` with the 0.2.0 binary first. Then install v0.1.2. Each client does one full resend.

## 0.1.2 - 2026-12-23

### Fixed

- A delta reply is committed only when the upstream sent `data: [DONE]` or a `finish_reason`. Before, an upstream error event inside a 200 stream, or a stream that ended early, was saved as a complete turn and confirmed with `delta.done`. Such a turn now fails with `upstream_error`, and the session keeps its last committed turn.
- The default `MAX_BODY_MB` is 90 (was 16). A session that grew past 16 MiB in small deltas could not do its full resend after an eviction or a proxy restart, and got 413.

### Upgrade notes

- A restart clears the sessions and media, because the cache is in RAM. Each client then does one full resend.
- A client can now retry a turn that looked successful before. The provider can bill that retry.

## 0.1.1 - 2026-12-23

### Added

- `delta-proxy monitor`: a live terminal view of requests, sessions and the media cache. `--once` prints one plain text snapshot.
