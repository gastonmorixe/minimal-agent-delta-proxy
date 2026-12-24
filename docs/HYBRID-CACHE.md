# Hybrid session and media cache

Status: accepted by five reviewers (storage, consistency, reliability, performance, security) on 2026-12-23. The rule IDs (P, S, T, C, O) are stable: use them in tests and commits.

## Principle

**The cache never fails a turn.** The client holds the full history, so each cache loss costs at most one full resend. A cache fault must not stop an agent, give a wrong prompt, lose a paid reply, cause a second paid call, or keep plaintext after its deletion.

## Protocol

**P1. Hash.** The prefix hash proves which stored history the proxy uses, in any layer. It covers every field of an image part: only the base64 bytes are replaced with their SHA-256. `canon` stays 1 (the upgrade restart clears all v0.1.1 sessions). `serde_json` uses `float_roundtrip`. The client fingerprint covers the same image fields. `image_ref` carries `media_type` and `detail`, and the proxy uses them. With no `media_type`, or an empty one, use the type of the upload in this request, else the type of the last upload of these bytes by this tenant.

**P2. Client check.** Before a resume, the client compares tool names and parsed arguments of the last assistant message with its own copy. Different or not parseable: use an earlier checkpoint or a full resend.

**P3. Complete replies only.** An SSE error event fails the turn. A turn is complete after `[DONE]` or a `finish_reason`. If neither arrives, send `upstream_error`, never a clean close. After a `finish_reason`, a transport error or an SSE error event does not fail the turn, and the proxy does not forward that event.

**P4. Nothing stored.** If a complete reply cannot be stored in any layer, send `delta.done` with `prefix_len: 0`, `prefix_hash: ""` and `cache_durable: false`. The client keeps the reply and sends the full history next time (tested with both client versions). 507 `cache_capacity` and 503 `cache_unavailable` are removed.

**P5. Body limit.** `max_body_mb` is the only size limit. Default 90: a full resend must fit, and Cloudflare probably stops a body above 100 MB on small plans. Warn at 75 %.

**P6. Busy session.** The proxy waits up to 10 s. Then it serves the turn from the last committed version with the normal prefix check, stores nothing and answers as in P4. `turn_in_flight` is no longer sent.

## Storage

**S1. Files.** One self-verifying file per session and per image. No HEAD, manifests, index, checkpoints or generations. A fixed 256-byte header has its own checksum and holds format version, tenant hash, kind, id hash, creation time, TTL, and payload length and checksum. The key in the header must equal the path. Never update a header in place. Last use is the file mtime. Expiry is mtime plus TTL.

**S2. Images once.** A session file stores each base64 image as a reference: SHA-256, exact URL prefix and all other fields. Extract an image only if re-encoding gives the same string. Write images first, then the session. Keep the references outside the message JSON, because client content can look like a reference. Images are shared only within one tenant. The TTL of an image is the largest of the media TTL and the TTL of each session that uses it: if the header TTL is too short, write the file again. Each session write touches its images. If a touch fails or finds no file, write the image again from RAM. A session counts as saved only while all its images are on disk. If that fails, `cache_durable` is false. A missing or bad image makes the session a clean miss. No reference counts. After its last session expires, an image can stay until its own expiry. A purge removes it at once. In RAM one shared buffer holds each image.

**S3. Write.** Temporary file in the target directory, sync, rename, directory sync. macOS: `F_BARRIERFSYNC` for the file, or `fsync` if the volume refuses it. Linux: `fsync`. Set the mtime to the real last use on the temporary file, before the rename. `cache_durable: true` means that the session and all its images survive a proxy crash or restart. It does not promise survival of a power failure.

**S4. Bad files.** A failed checksum, unknown version or wrong key is a clean miss, and the file is deleted. An I/O or permission error is a miss that deletes nothing. A decision about a file never removes newer RAM data. If owner, type and link count are right but the mode is wrong, set the private mode again and continue.

**S5. Store identity.** The home marker holds, for each store: ID, absolute path, whether it was on the home volume at creation, and state (`creating`, `active`, `delete`). Write the marker first with `creating`, then `LOCK` with the same ID, then `active`. Startup finishes `creating`, if the volume still matches the home-volume flag, else `missing`. If the directory cannot be made and nothing is at the path, remove the new entry again: the volume is possibly not mounted yet, and then the flag is wrong. The ID is in its own file, written by rename. Never replace the `LOCK` inode, because the flock belongs to it. If the marker says `creating` or `active` for this path and the directory holds only our file names, make the missing `LOCK` or ID again. This rule comes before `foreign`. If the store has our format but another ID, take the lock and adopt it with a new ID in both places. A nonempty directory without our `LOCK` is not ours: `degraded`, delete nothing. A missing path is created again only if the marker says that it was on the home volume. Only an absent marker means that there are no stores. A damaged or empty marker is an `io_error`. A reset by the user keeps it as `cache.stores.bad` and starts a new marker. While that file exists, purge and reset do their work in the known stores but report failure, because other stores can hold plaintext. The user checks the paths in it and then removes it. Do not use a new device check, because an unmounted `/Volumes/X` has the device number of the home volume.

**S6. Safety checks.** Keep owner, type, symlink, hard link and network filesystem checks. A wrong mode on our own store directory, `LOCK`, ID, marker, tenant directory or file is repaired, not refused. The parent of each file must be a real directory of this user. Check root, `LOCK` and ID before each write and each delete. If the check fails, the store is unreachable and the delete stays pending. A missing store on the home volume counts as deleted. A symlink or another object at its path does not: it is `foreign` and the entry stays.

## Threads and states

**T1. RAM first.** RAM and the index never wait for disk. Commit to RAM, then ask the disk thread to save. Parse and prefix hash run in the task of the turn, with `spawn_blocking` for large sessions. The disk thread serializes the session for the file, so a slow save delays no other turn in RAM. A full RAM job queue waits. It never gives an error.

**T2. Disk thread.** One thread does all file I/O. It keeps one wanted state per key: newest version or deleted. So its queue is bounded by the number of keys, and unsaved data by `ram.max_mib`. Check the wanted state before each rename and after each call. If it changed, apply the new state next. A file stays in the index until its unlink succeeds. Deletes run in every state, are never dropped and are retried.

**T3. Deadline.** A turn waits at most 3 s in total for disk. A late read is a clean miss and deletes nothing. A late write gives `cache_durable: false` and continues in the background. Do not wait in `degraded`, or while the current disk call is older than 3 s. Exception: with reason `full`, reads continue with the 3 s limit.

**T4. States.** `ok`, or `degraded` with a reason: `full`, `io_error`, `hung` (one call above 10 s), `missing`, `locked`, `foreign`. If a write fails but a probe passes, the fault belongs to that key: skip it until its next version or its next retry (T5 backoff), and stay `ok`. The same applies to a directory that the scan cannot read: finish the scan without it (`scan=partial`) and scan again with the T5 backoff.

**T5. Recovery.** Probe after 5 s, then double up to 5 min. For `full`, read the free space each 30 s and require `min_free_mib` plus 256 MiB. Reset the backoff after 15 min in `ok`. The probe runs the complete open procedure. After each reason except `full`, scan again: a file record counts only when the scan confirms it. Then save unsaved entries, live turns first. RAM always wins over disk.

**T6. Panic.** Catch a panic per job, drop that key (not a newer version in RAM) and continue. If shared state can be damaged, clear RAM and scan again. Active streams own their data and continue. A cache panic never stops the process.

## Capacity and lifetime

**C1. Eviction.** Expired first, then least recently used, in bounded batches. Protect only entries of active turns (not from expiry, see C2) and all images of the session that is saved now. Disk eviction removes only the file: a RAM copy stays and is saved again after the T5 backoff. A save evicts only entries that are less recently used than its own. Count allocated blocks, temporary files and old copies. No `max_mib` eviction before the startup scan ends. For `min_free_mib`: stop if free space does not rise after two batches, or after 256 MiB in one hour. Then `degraded`, reason `full`. In RAM, evict entries that are also on disk first. The limit applies after loads from disk too.

**C2. Lifetime.** Only `session_ttl_secs` and `media_ttl_secs`. At startup, expiry is at most mtime plus the present TTL. Expiry also removes the stored data of an active turn: the turn owns its copy, and its commit stores it again. A file from more than 5 minutes in the future is deleted. An entry with such a time gets the present time, and its file too. An evicted or expired entry also queues the delete of its disk copy if RAM was newer.

**C3. Deletion.** Expired plaintext is gone within two sweeps. Purge and reset work by path and also delete temporary files. They sync all touched directories and their parents, also with zero matches, then use one `F_FULLFSYNC`, and only then report success. They fail if a store is unreachable or after 60 s. The deletion then stays in the marker and continues. Unfinished deletions stay in the marker (`delete`) and startup continues them. RAM serves at once. Only disk reads wait for an unfinished reset. A store that the configuration no longer uses gets state `delete`. If its deletion fails, the disk thread tries again with the T5 backoff, also with RAM only. No turn waits for it. Before automatic deletion, take `LOCK` and compare the ID with the marker. Different or absent: delete nothing and stay pending, also in `creating`. Only a purge or reset by the user can continue. The deletion of a store is a normal open and reset, then remove the marker entry, then ID and `LOCK`. A crash after the marker step can leave `LOCK` and ID, but no plaintext. If the configuration uses that path again, finish the deletion first, then use the store again. Delete only exact file names that we make, regular files only, no symlinks, `rmdir` only. Snapshots and backups are outside this promise. A power failure can restore an older copy with its older expiry.

## Operation

**O1. Startup.** Take the home lock (wait 30 s), open the port, then open the store and scan on the disk thread. Scan names, sizes, times and headers in batches of 256, with live requests between them. A requested key is read directly. The scan deletes temporary files. Only an invalid configuration, a locked home or a port that is in use stops startup.

**O2. Shutdown.** On SIGTERM refuse new turns, wait for active turns (up to 40 s on macOS, 120 s on other systems), then up to 15 s for unsaved entries. The service timeout is 60 s on macOS, because launchd on macOS 27 permits no more, and 150 s with systemd. On macOS, `deploy.sh` waits up to 160 s for the old process, because an older service can have 150 s. Log what was lost.

**O3. Configuration.** `layers` (`["ram"]` or both), `ram.max_mib` 2048, `disk.path`, `disk.max_mib` 5120, `disk.min_free_mib` 1024, and `max_body_mb` 90. Lifetimes stay 24 h by default. Only an explicit `cache.layers` or `CACHE_LAYERS` enables disk. An unknown `cache` key gives a warning, not a stop. `media_cap_mb` stays as a legacy key.

**O4. Visibility.** First monitor line: the version and short commit of the running server (`-dirty` for uncommitted changes), then `restart_safe=yes|no`, reason, unsaved sessions and bytes, active turns. If the monitor is a different build, it says so. The monitor reads an atomic snapshot. `/readyz` is ready while the process serves, also in `degraded`, with an empty body. The monitor says `disk=opening` until the first probe passes. The log uses fixed words, has no provider error bodies, and never panics or blocks a turn.

**O5. Performance targets.** At most 2 `prefix_hash` runs per resume. No `F_FULLFSYNC` in a turn. Bytes written without a new image: at most 1.2 x session text + 64 KB. Commit p95 on this Mac, from the end of the reply to `delta.done`, touches included, load below 8: 20 ms at 4 MB. Goal: 20 ms at 20 MB and with 500 small images (measured after todo 006 part A and todo 013 on this Mac, load 3 to 6: 20 MB text p95 6.4 to 11.7 ms (median 4.4 ms), 500 images p95 12.5 to 14.8 ms; 500 image touches alone: median 5.6 ms, before 13.1 ms). The 3 s limit of T3 bounds the delay. Use counters in CI and times only as a local benchmark. 40 simultaneous turns: zero errors. 3 s stall per sync with 24 sessions: zero errors. Footprint for one 20 MB session: goal 300 MB, and at most 10 % growth from turn 30 to turn 100. `sha2/asm` on ARM.

**Removed:** `on_disk_error`, disk-only and disk-first modes, promotion switch, per-layer idle and age limits, entry, tenant, media and count caps, watermarks, `sweep_secs`, `checkpoint_mib`.
