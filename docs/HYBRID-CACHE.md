# Hybrid session and media cache

**Proposed, not implemented.** See the [implementation plan](HYBRID-CACHE-PLAN.md) and [current architecture](ARCHITECTURE.md). The settings below are not valid in the current release.

## Problem statement

A proxy restart clears the session map and media cache. The client may have only a prefix hash and references to files it already sent. A full resend can be expensive or impossible.

## Solution

Read from RAM first. Store every successful turn on local disk before sending `delta.done`. After a restart, open the store without loading all the conversations. Load only the requested session and media. Put them back in RAM if they fit.

Example: a client uploads an image and receives a prefix for turn 1. Stop the proxy immediately. Restart with the same home, tenant and settings. Turn 2 sends that prefix, new text and a reference to the same image, without the image bytes. The proxy must send the same messages to the provider as an uninterrupted proxy. Turn 3 can read the hot entries from RAM.

This guarantee covers **committed, unexpired, unevicted state**. It does not save provider KV tensors. Rebuilding the same prompt prefix preserves the opportunity for upstream KV reuse. The provider controls whether that cache survives.

## User stories

1. As a client, I want to continue a confirmed turn after a crash without replaying the conversation.
2. As a client, I want to use an uploaded file again without sending its bytes twice.
3. As a client, I want to rewind to a valid prefix after a restart, even if a separate media lookup has expired.
4. As an operator, I want to change read priority without changing which writes survive a restart.
5. As an operator, I want a RAM-only mode for sensitive data and a disk-only mode for small hosts.
6. As an operator, I want independent storage limits and retention rules so a busy tenant cannot consume the whole host.
7. As an operator, I want to choose explicitly between durable service and temporary volatile service during an outage.
8. As an operator, I want to see when requests use a fallback, when data expires and when storage is unsafe.

## Implementation decisions

### Configuration and defaults

Add a `cache` object to `config.jsonc`. The array order is the read priority, from highest to lowest. An omitted backend is off. There is no separate mode switch. These are the proposed defaults for new installations:

```json
{
  "session_ttl_secs": 86400,
  "media_ttl_secs": 86400,
  "cache": {
    "layers": ["ram", "disk"],
    "on_disk_error": "require_disk",
    "promote": true,
    "sweep_secs": 60,
    "ram": {
      "max_mib": 2048,
      "max_sessions": 10000,
      "max_media": 50000,
      "idle_secs": 1800,
      "high_pct": 90,
      "low_pct": 75
    },
    "disk": {
      "path": "cache",
      "max_mib": 5120,
      "max_sessions": 50000,
      "max_media": 200000,
      "idle_secs": 86400,
      "high_pct": 90,
      "low_pct": 80,
      "min_free_mib": 1024,
      "checkpoint_mib": 64
    }
  }
}
```

The budgets are ceilings, not preallocations. One MiB is 1,048,576 bytes. The 2 GiB RAM budget includes sessions and media together. The 5 GiB disk budget covers the whole cache directory, not just live payloads. Keep another 1 GiB free on the volume.

| `cache.layers` | Lookup on a miss | Successful write | After restart |
| --- | --- | --- | --- |
| `["ram", "disk"]` | RAM then disk, promote a disk hit by default | Commit disk, then fill RAM if possible | Read disk on demand |
| `["disk", "ram"]` | Disk then a verified current RAM copy | Same as above, keep a warm RAM copy | Disk is already first |
| `["disk"]` | Disk only | Commit disk | Read disk on demand |
| `["ram"]` | RAM only | Commit RAM before `delta.done` | Empty by design |

Disk-only still needs request buffers, locks and an in-memory metadata index, but retains no payloads in RAM. RAM-only must not create or open the disk cache. On a host that used disk before, it must retire the previous store identity before admitting turns. Each mode uses the same stack for sessions and media. This avoids a durable session with a volatile dependency.

Examples, each a complete override of the defaults shown above for the fields supplied:

```json
{"cache":{"layers":["ram"],"ram":{"max_mib":512,"idle_secs":86400}}}
```

```json
{"cache":{"layers":["disk"],"disk":{"max_mib":10240,"idle_secs":604800}},"session_ttl_secs":604800,"media_ttl_secs":604800}
```

```json
{"cache":{"layers":["disk","ram"],"on_disk_error":"allow_volatile","ram":{"max_mib":256,"idle_secs":900}}}
```

```json
{"cache":{"layers":["ram","disk"],"promote":false,"ram":{"idle_secs":300},"disk":{"max_mib":8192}}}
```

- Merge nested settings by field. Arrays replace the whole list. Environment overrides JSONC, then built-ins. Use `CACHE_LAYERS=ram,disk`, `CACHE_ON_DISK_ERROR=require_disk`, `CACHE_RAM_MAX_MIB=2048`, etc. Uppercase the dotted path and replace dots with underscores. Parse booleans as `true` or `false` and sizes, counts and seconds as positive integers. Apply changes at restart.
- Reject empty, duplicate or unknown layers, unknown cache keys, overflow, unusable paths, and thresholds outside `0 < low_pct < high_pct < 100`. Reject `allow_volatile` unless both layers are present. In RAM-only mode the omitted disk policy has no effect. Reject a disk budget too small for one minimum record, commit files and checkpoint space. Validate before listening.
- Optional per layer: `max_age_secs` imposes an absolute lifetime from creation, `max_entry_mib` limits a single stored record, `tenant_max_mib` limits one tenant and `media_max_mib` limits the standalone media index and payload. Omitted means no extra limit. Subcaps must fit the parent. Keep the existing body and reply limits. Never silently truncate a session.
- Honor an explicitly set legacy `MEDIA_CAP_MB` or `media_cap_mb` as `ram.media_max_mib` in MiB, not as the disk cap. Apply environment precedence first. Reject two spellings at the same level. Warn when disk-only ignores a legacy RAM cap. Do not turn today's implicit 256 MiB value into a second hidden default.
- `promote` controls RAM admission on disk reads only. New writes still populate both layers. Single-layer configurations ignore promotion. If RAM is full or a record exceeds its entry cap, skip the RAM copy when disk is authoritative.

### What the order means

Read priority does not set write order. With disk enabled, disk owns the committed version. RAM is a copy, not a second history. Each lookup has one of four outcomes:

| Outcome | Action |
| --- | --- |
| Valid hit | Use it. On a disk hit, optionally fill RAM. Do not promote an older version over a newer one. |
| Local miss, local expiry or size bypass | Try the next eligible layer. A RAM eviction does not delete the disk record. |
| Authoritative deletion, expiry or confirmed absence | Invalidate any copy. Never use an older RAM entry to undo an eviction, reset or purge. |
| Backend error or unknown version | Follow the failure policy below. An I/O error is not a cache miss. |

Keep a version and store generation with each RAM copy. Serialize commits, expiry, eviction and promotion for each scoped key. Block or invalidate old copies before a disk mutation becomes visible. A reader must not see an old copy between commit and RAM update. With one writer process, RAM hits need no disk payload read. Disk-first can use RAM on a known transient read failure only when the generation and version are still certain and the required write can succeed. Never use RAM to mask corruption.

### Lifetimes and rotation

- Keep `x-delta-session-ttl` and `x-delta-media-ttl` and the current server clamps. The effective idle lifetime is the shorter of the request TTL and the layer's `idle_secs`. A RAM copy can never outlive its authoritative record. A header can shorten retention, not extend a server limit. Example: with defaults, 40 minutes idle removes the RAM copy, not the disk record. With a 10-minute header, both expire after 10 minutes idle.
- Store UTC creation time, last use, effective TTL and expiry on disk. Count downtime. Use monotonic elapsed time in process. Recheck expiry before any touch, even between sweeps. A clock rollback must not grant a fresh TTL. Reject implausible future timestamps and report clock errors. Reapply shorter server limits at startup without extending stored deadlines.
- Refresh session idle time on a successful turn. Refresh standalone media on validated upload or valid reference, including RAM hits. Persist those touches before confirming the turn. Promotion alone never renews disk TTL. An absolute age limit does not slide. A new full reset starts a new session lifetime.
- Sweep each layer in bounded batches every `sweep_secs` and on admission pressure. Expired records go first. When projected bytes or counts reach the high mark, remove least recently used eligible entries down to the low mark, then retry admission. Break ties by stable key. Enforce tenant and media subcaps within their own scope first. Do not evict unrelated tenants to satisfy one tenant's quota.
- Never evict the prior committed session of an active turn, data needed by the pending commit or a record in use. A pinned turn may finish after its idle deadline. Recheck hard age before commit. If no safe victim exists, bypass optional RAM or reject a required write. Do not delete the old session to make room for a replacement that might fail.
- Count RAM allocations for retained messages, encoded media, keys and index overhead. Count shared buffers once. Bound temporary requests and queued work separately. The RAM cap is not an RSS limit. Charge disk quotas by stored bytes and metadata, then enforce the actual directory and free-space bounds separately.
- Before admission, reserve peak allocated space for old and new files, directory blocks, temporary files, manifests, a replacement index and cleanup. Count orphans until reclaimed. Track allocations on writes and deletes, reconcile with filesystem metadata and check actual free space. If cleanup cannot protect both `max_mib` and `min_free_mib`, refuse the write.

### Plain files on macOS and Linux

Use a local filesystem with reliable locks, atomic same-directory rename and durable file and directory sync. Hold an exclusive `flock` on a stable `LOCK` file for the life of the store. Serialize mutations on one worker with a bounded queue. Do not hold a global cache lock across I/O or an upstream stream.

Example under `cache/` with shortened hashes and numbers:

```text
LOCK
HEAD
g7/index/3.jsonl
g7/commits/42.json
g7/sessions/ab/ab12/ef/ef34/42.json
g7/media/ab/ab12/90/9012/42.url
```

Hash the existing resolved tenant with SHA-256. Hash the tenant digest, record kind and session ID or normalized media SHA-256 as a length-prefixed tuple. For each digest use its first two hex digits for fanout and all 64 for the name. Use fixed-width numbers and bounded temporary names. Never put raw keys in paths or metadata.

- Each immutable session JSON snapshot holds the complete expanded messages including the assistant, prefix hash and length, canonicalization version and revision. An immutable media file holds the exact data URL including type, with no added newline.
- Charge embedded images to the session as well as the standalone media cache. Media expiry stops new references without changing past messages. A privacy purge must remove both. Never persist `in_flight`, mutexes, monotonic timestamps, request headers, proxy keys or upstream credentials.
- A checksummed `HEAD` names the format, active store generation, index generation and checkpoint sequence, latest committed manifest sequence and digests of both files. Start with an empty index at sequence zero and no manifest. Advance the store generation on reset, the index generation on checkpoint and the commit sequence by one per mutation within a store generation. Never wrap counters.

### State and commit boundary

1. Authenticate and resolve the tenant. Validate the envelope and uploaded media. Reserve the session key in process before any lazy load. Reject overlap with `409 turn_in_flight`. Track active keys even when RAM storage is off.
2. Fetch the required state, including only the media referenced by new messages. Check prefix length and hash as today. Preserve rewind and empty-prefix replacement. Keep the last committed revision intact. Stage uploads and touches for this turn. Unlike today's early media insertion, a failed turn makes no promise of a reusable upload.
3. Check known size and capacity limits before calling upstream. Stream normally. On cancellation or upstream failure before commit, discard staged state and release pins. Do not publish partial assistant output.
4. On success, compute the new prefix with the current canonicalization. Check expected revisions and select evictions under the writer lock. Protect the full turn from self-eviction. Commit all changes together as described below. RAM-only applies the same all-or-nothing rule in memory.
5. Publish or invalidate RAM copies, release the reservation, then send `delta.done`. No success trailer before the required commit. If the process dies after commit but before the trailer arrives, the new version may exist. A retry must use normal prefix checks and rewind, not append blindly. This does not guarantee exactly-once upstream calls.

Publish each file by writing a temporary sibling, syncing it, renaming it atomically and syncing all changed directories, including new ancestors, from the bottom up. Use `fsync` for directories and Linux files. Require `F_FULLFSYNC` for macOS files. Refuse storage that cannot meet these guarantees.

1. Publish all new payload files and finish directory syncs before publishing the manifest.
2. Publish one compact JSON manifest per turn. Include generation, sequence, previous manifest name and checksum, scoped key hashes, revisions, payload references with lengths and checksums, lifetime metadata, touches and evictions. Use the same protocol for expiry and purge.
3. Atomically replace and sync `HEAD` last. Only durable `HEAD` commits the turn. A renamed manifest alone does not. Update the in-memory index before releasing blocked readers.

### Checkpoints and recovery

Periodically write a compact JSONL snapshot with generation, sequence, last manifest digest and one metadata row per live key. Checkpoint after large purges and before pending replay would exceed `checkpoint_mib` or 1024 manifests. Bound each manifest to the replay budget. Pause mutations, publish the new index, then switch `HEAD` durably without changing the commit sequence. Stop writes if checkpoint failure would break the bound.

At startup verify the identity, `HEAD`, selected index and latest manifest even if the index includes it. Replay only the contiguous, digest-linked manifests after the checkpoint through the exact sequence in `HEAD`. Ignore uncommitted files beyond it. Missing tails, gaps, bad checksums, unknown formats or generation mismatches block startup. Never select an older index or revision to hide damage.

Build a hash map by scoped key, ordered expiry and LRU indexes and quota counters, even in disk-only mode. Do not scan payloads. On demand verify length, checksum, format and session prefix or media hash. A missing or corrupt referenced file is an error, not a miss. Never substitute RAM or an older file.

After a durable checkpoint, keep the selected index, the `HEAD` manifest and all later commits needed for replay. Reclaim obsolete indexes and covered manifests under the writer lock. In bounded batches remove abandoned temporary files and orphan payloads only after validating recovery state. Protect all references from the selected index and retained manifests, active readers and staged writes. Sync changed directories after deletion. Before reusing a sequence or index number after a crash, reclaim any conflicting unpublished files under these rules. Never reclaim while the commit outcome is uncertain.

### Failure policy

A valid configuration always has a cache. Hardware can still fail. When no eligible layer can commit, reject the turn rather than report success with no cache.

| Condition | Required behavior |
| --- | --- |
| RAM entry cannot fit or optional RAM layer fails | Continue on disk. Drop unsafe copies. Resume RAM admission on recovery. |
| Disk missing, locked, corrupt or inaccessible at startup | Fail startup in disk modes. Never silently create a replacement for a known missing store. Only initialize a new store on first use or explicit reset. |
| Disk unavailable or full during a turn, default `require_disk` | Try bounded cleanup for capacity. Otherwise fail the turn even if RAM has the prefix. Resume after a successful integrity and write probe. |
| Both layers unavailable, or sole layer unusable | Stop admitting delta turns. Keep liveness and plain passthrough independent. Report not ready for delta. |
| All eligible lookups are clean misses | Preserve `409 session_unknown` for a missing prefix and `422 media_missing` for a missing reference. Empty-prefix requests can start a new session. Preserve `409 prefix_mismatch` for a bad prefix. |

Before headers use `503 cache_unavailable` for transient failures and `507 cache_capacity` for a required record that cannot fit. After headers use an SSE error with the corresponding code, close the failed stream and omit `delta.done`. Release reservations before a retry. If commit outcome is uncertain, block affected keys until recovery establishes the committed revision. Do not retry the provider automatically.

**Optional `allow_volatile`** trades restart safety for availability. It is not the default. Permit it only for a known runtime disk outage with an unambiguous last commit and enough RAM. Do not activate it on corruption, lock loss, format mismatch or an oversized record. Drain pending disk work first.

- Keep a small, durable store identity and status file under the proxy home, outside the cache directory. Match it to the store generation in `HEAD`. Before the first volatile write, atomically mark that generation unsafe, sync the file and parent directory, and stop all disk reads and writes. If this fails, reject the turn. Never assume a failed volume can record its own outage.
- During fallback, only verified RAM entries and new full resets can proceed. Unknown disk-only state returns `503`, not a false miss. Mark volatile successes in `delta.done` with `cache_durable: false` and show a persistent monitor warning. RAM-only mode also reports `false`. Durable successes report `true`. Validate client support before rollout.
- Never merge an old disk copy automatically. After fallback, require an explicit operator reset to a fresh generation before resuming disk service. Warn that this discards the old cache and volatile state. A restart with an unsafe marker refuses disk service until reset. Retain the marker until the replacement is durable. The same reset rule applies when returning to disk after operating RAM-only. On switching to RAM-only, mark any existing store identity retired before serving. If that is impossible, require a separate clean home. A new RAM-only installation needs no cache files.

### Privacy and operations

Resolve relative disk paths under `DELTA_PROXY_HOME`. Permit a dedicated absolute local path. Refuse unsafe ownership, symlink escapes, shared writers and network filesystems. Use directories `0700` and files `0600` including temporary files and markers. The store contains plaintext conversation and media. Use an encrypted volume where needed, exclude the cache from normal backups and choose RAM-only where persistent storage is prohibited. TTL removes logical access, not forensic traces.

Provide offline status, tenant purge and full reset operations under the store lock. Require explicit confirmation for deletion. Never log payloads, credentials, session IDs, hashes or raw tenant identifiers. Expose aggregate layer health, read order, durable or volatile mode, bytes, limits, counts, hits, misses, promotions, bypasses, expiry, LRU evictions, commit failures and latency. Separate disk payload reads from metadata writes. Keep `/healthz` as liveness. Add a readiness check for delta without exposing storage details publicly.

## Testing decisions

Use the existing HTTP router and fake upstream to assert the exact rebuilt request, SSE trailer and error behavior. For durability, run a real child proxy against a temporary home and restart it, including a hard kill. A mocked store is not evidence of persistence. Use controlled clocks and storage faults for timing and failure cases. See the [acceptance matrix](HYBRID-CACHE-PLAN.md#acceptance-matrix).

## Out of scope

Provider KV snapshots, shared stores across proxy processes, replication, deferred disk writes, a new client delta protocol and guaranteed retention after eviction. The cache is not a backup.
