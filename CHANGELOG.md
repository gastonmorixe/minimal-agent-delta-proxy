# Changelog

Notable changes to `delta-proxy`. Versions follow semver.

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
