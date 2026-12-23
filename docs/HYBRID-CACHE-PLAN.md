# Hybrid cache implementation plan

It implements the [cache specification](HYBRID-CACHE.md). The rule IDs are in that file.

1. **Storage engine** (`src/store.rs`): S1, S3 to S6, C1 to C3 for files, the disk side of T2, T5 and T6, and fault points for tests. It replaces `src/disk.rs`.
2. **Coordinator** (`src/cache.rs`, `src/main.rs`, `src/config.rs`): P1, P3 to P6, S2, T1 to T6, C1, C2, O1 to O3.
3. **Operation** (`src/offline.rs`, `src/monitor.rs`, `src/dashboard.rs`, `deploy/`, docs): C3 commands, O2, O4.
4. **Client** (`ma-llm-generic-endpoint-plugin` in the plugins repo): the P1 fingerprint and `media_type`, P2, P4.
5. **Verification**: crash, hang and full-volume tests with a child process, on macOS and Linux. The O5 counters run in CI.

## Release test

Send a turn with an image and a tool call. Kill the proxy immediately after `delta.done`. Start it again with the same home. Send only the prefix, a new message and `image_ref`. The provider body must equal the body of an uninterrupted run, with no history resend and no second upload.
