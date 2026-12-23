# Changelog

Notable changes to `delta-proxy`. Versions follow semver.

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
