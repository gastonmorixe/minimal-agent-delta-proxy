# Hybrid cache implementation plan

**Status: proposed.** This plan implements the [cache specification](HYBRID-CACHE.md). No settings in that spec are active yet.

## Release test

Run a real proxy with a temporary home and a fake provider. Send a turn with an image and a tool call. Save the `delta.done` prefix. Kill only the test child immediately after the trailer. Start a new child with the same home. Send only the prefix, new messages and `image_ref`. Compare the provider request and next prefix against an uninterrupted control run. Require no history replay, no second upload and no load of unrelated payloads. Repeat with disk only.

This is the first test to write and the last test to run before release. A graceful shutdown alone cannot prove this works.

## Work sequence

Each step depends on the previous one. Keep unfinished behavior behind explicit test configuration. Do not expose a setting until the behavior it selects works.

### 1. Establish the current wire contract

- [ ] Extend the HTTP and fake upstream tests in `src/main.rs`. Add a process harness under `tests/` with isolated config, keys, ports and temporary storage. Never use the active service home.
- [ ] Capture an uninterrupted conversation, rewind, full reset, missing media, tenant mismatch and failed stream. Include an image inside past messages and a separate reference in a new message.
- [ ] Demonstrate the restart failure on the current binary. Preserve this as the release test, not as a permanent expected failure.

**Exit:** the control succeeds and the old binary cannot resume after a restart.

### 2. Move state access behind one cache interface

- [ ] Replace direct mutation of `App.sessions` and `App.media` in `src/main.rs` with a cache coordinator. It owns session reservations, lookup, staged media, commit, abort and aggregate reporting. Keep protocol validation, `prefix_hash`, `expand_refs` and SSE framing in the handler.
- [ ] Implement RAM-only first. Store an immutable committed snapshot. Keep in-flight reservations separate from stored data. Preserve `InFlightGuard` cleanup on cancellation and panic. Do not hold a mutex during upstream I/O.
- [ ] Add settings parsing in `src/config.rs`, with JSONC and environment tests. Check the legacy media cap and prevent implicit defaults from overriding explicit values. Keep the existing tenant derivation in `src/upstream.rs`.
- [ ] Add byte and count accounting, bounded LRU and expiry indexes, pinned entries and a controllable clock. Make staged media available to its own turn before admission. Test the change from early insertion to commit on success only.

**Exit:** RAM-only passes the wire tests, failed turns leave the prior snapshot intact, and concurrent turns for a cold key cannot both start.

### 3. Prove durable recovery with disk only

- [ ] Use plain files on a local file system on macOS and Linux. In `src/home.rs`, verify the private directory and owner. Hold an exclusive `flock` on a stable lock file for the life of the store. Check the durable store identity, format version and active generation before use.
- [ ] Split paths into subdirectories by tenant hash and key hash. Never use raw IDs in paths. Give each revision a unique immutable file. Store a JSON session snapshot with expanded messages. Store each media data URL as exact bytes in a separate file. Session reads must not depend on media files.
- [ ] Serialize commits on a bounded blocking worker. Check expected revisions. Increase the sequence for each commit and the generation for each reset. Never reuse a generation or wrap either counter. Keep the reservation through commit even if the HTTP task stops.
- [ ] Write each new payload to a temporary file in its target directory. Sync the file, rename it and sync all affected directories, including parents of new directories. Finish this for all payloads before publishing the manifest.
- [ ] Publish one compact JSON commit manifest per turn. Include generation, sequence, session and media references, revisions, sizes, checksums, expiry, touches and evictions. Use the same write, sync, atomic rename and directory sync steps. Link each manifest to its predecessor by name and checksum.
- [ ] Atomically replace `HEAD` with the same sync steps. It identifies the active generation, index generation and latest committed manifest by sequence, name and checksum. Only after `HEAD` is durable, update the live index and send the success trailer. Stop serving the affected store if publication has an unknown outcome.
- [ ] Periodically publish a new compact JSONL index snapshot with the generation, last sequence, live metadata and a checksum. Use the same atomic write and sync steps. Switch `HEAD` to the new index before removing covered manifests. Keep the manifest named by `HEAD`. Limit later manifests by count and bytes. Pause commits if rotation cannot keep replay within both limits.
- [ ] At startup, validate `HEAD`, its index and its latest manifest. Follow the chain back to the index boundary. Replay only later manifests in sequence for the active generation. Ignore unreferenced files even if newer. Rebuild expiry and last-use indexes without scanning payloads. Check payload size and checksum on demand. Treat gaps, corrupt metadata and missing or corrupt referenced files as faults. Never fall back to an older snapshot, revision or RAM copy.
- [ ] Exercise real file and directory `fsync` on both systems and `F_FULLFSYNC` on macOS files. Fail closed if required syncs fail. Inject write, sync and rename failures. Kill the test child at each publication step, during rotation and before trailer delivery. Verify a complete old or new turn, never a mixture.

**Exit:** the release test passes in disk-only mode. A second writer, wrong identity, invalid format or unsafe path cannot overwrite the store.

### 4. Combine the layers and enforce limits

- [ ] Implement both priority orders and optional promotion. Invalidate stale RAM copies on replacement, eviction, reset and expiry. Serialize concurrent updates to shared media. Test a delayed promotion racing a newer commit.
- [ ] Persist idle touches on RAM hits. Use a short RAM residence time and a longer disk lifetime. Verify an unchanged deadline across shutdown and restart. Test shorter headers and absolute age limits.
- [ ] Apply per-layer budgets, tenant and media subcaps, high and low marks and periodic cleanup. Reject impossible admissions before upstream when known. Keep the old revision if the final reply is too large.
- [ ] Budget for old and new payloads, manifests, index rotation, temporary files, orphans and a free-space reserve. Bound the writer queue. Test admission under writer pressure and with a reader that pins an old revision.
- [ ] Clean up temporary files and orphans in background batches. Limit entries inspected, bytes removed and time per pass. Resume from a cursor. Skip live, staged and pinned files. Test repeated crashes and a full cleanup backlog.

**Exit:** both hybrid orders pass the release test. A warm RAM-first read avoids disk payload reads. A cold start reads only metadata. Capacity tests show no silent loss of a confirmed active turn.

### 5. Handle failed backends and recovery

- [ ] Implement strict disk behavior first. Distinguish a clean miss, local bypass, unavailable backend, capacity failure and unknown commit outcome. Test HTTP errors before streaming and SSE failures after headers.
- [ ] Add offline status, tenant purge and confirmed full reset under the exclusive lock. Check identity before deleting any files. Refuse paths outside the owned store. Test recovery after interruption of a reset.
- [ ] Add opt-in volatile mode only after the unsafe-generation marker is durable and tested. Verify that marker write failure blocks fallback. Kill the proxy during each transition. Never resume from an older generation after a volatile acknowledgement.
- [ ] Add delta readiness and aggregate cache statistics to the monitor. Show effective priority, mode, occupancy, hits, promotions, pressure, failures and commit latency. Check that labels and errors contain no request data.

**Exit:** no mode reports success without a commit. Durable and volatile confirmations are distinguishable. No retry sees a stale version after a fault.

### 6. Release and upgrade

- [ ] Run `bun run check` and the process suite on macOS and Linux. Verify release builds and private directories with both launchd and systemd service identities. Check client compatibility with `cache_durable` and streamed cache errors.
- [ ] Compare RAM-only, disk-only and both hybrid orders with small text, large histories, repeated images and concurrent tenants. Record median and p95 lookup and final commit times, cold restart time, peak RSS, maximum directory size and bytes written per turn. Compare warm reads against the existing RAM path. Investigate any full-store scan or unbounded growth before release.
- [ ] Update `README.md`, `docs/ARCHITECTURE.md`, the generated `config.jsonc` template and deployment notes. Show the effective disk location, plaintext retention, free-space requirement, RAM-only opt-out and how to reset safely.
- [ ] Use the hybrid defaults for new installs. For existing installs without an explicit cache setting, require an upgrade choice before first persistent use. The upgrade procedure must write the chosen configuration before replacing the running binary. Recommend hybrid and offer RAM-only. Never silently start saving old users' prompts to disk.
- [ ] Test on an isolated home first, then a single approved service. Confirm the service uses the same home after restart. Warn that sessions in the old RAM-only process cannot migrate. Arrange a one-time full resend for those clients.

**Exit:** the release test passes on both operating systems, upgrade does not silently change privacy policy, and the rollback drill below passes.

## Acceptance matrix

| Case | Required result |
| --- | --- |
| Empty list, unknown layer, duplicate backend, zero cap or bad thresholds | Fail validation before binding a port |
| RAM only, fresh home | No cache files. Cold restart requires replay |
| Disk only | No retained RAM payload tier. Resume after a hard stop |
| RAM first, disk first, promotion off | Correct lookup order and same committed prefix in each case |
| RAM too small for one valid session | Disk mode succeeds without admitting it to RAM. RAM-only rejects it |
| 40 minutes idle at default settings | RAM miss, disk hit and optional promotion |
| 10-minute TTL, restart after 11 minutes | Expired in both layers. No TTL reset on restart |
| Independent media expiry | Old messages still rebuild. A new missing reference returns 422 |
| Same session ID and media hash in two tenants | No cross-tenant read, touch, purge or replacement |
| Full replacement, rewind, cancelled stream, concurrent requests | Exact expected prefix, no half-turn, no stuck reservation |
| Failure before commit, after commit and after trailer | Old, new and new state respectively. No partial media batch |
| Disk full, I/O timeout or corrupt record | No false 409 or 422. No success trailer for a failed commit |
| Volatile fallback and subsequent restart | Explicit volatile result. Stale disk blocked until confirmed reset |
| Layer pressure and sweep racing a commit | No pinned victim. New state fits or previous state survives |
| Removed store, changed path, unsafe permissions or second writer | Refuse unsafe startup. Do not create a replacement store |
| Missing latest manifest, broken chain or corrupt current index | Stop recovery. Never select older files |
| Newer files not referenced by `HEAD` | Ignore them during recovery. Remove them in bounded cleanup passes |
| Crash during `HEAD` replacement or index rotation | Recover one complete state. Keep all acknowledged turns unless superseded or evicted |
| Replay count or byte limit reached | Rotate before further commits or refuse admission. Never scan payloads |
| No usable backend | No stateless delta success. Plain passthrough remains independent at runtime |

## Rollback drill

1. Drain requests. Stop the test process. Under the exclusive lock, record the store identity, file format version, generation and `HEAD` sequence. Do not log payloads.
2. Prefer a binary that supports the current `HEAD`, index, manifests and payload files. Changing read priority does not require a reset.
3. For RAM-only or a pre-cache binary, retire the disk generation first with the new offline tool. Tell clients to resend full state. Do not delete store files or point `HEAD` at an older commit.
4. Before re-enabling disk after volatile writes, require a confirmed fresh generation. Verify that a prefix from the retired generation cannot resume. Never restore an old snapshot over newer client history.
