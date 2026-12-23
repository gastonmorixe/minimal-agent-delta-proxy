# Hybrid cache: open work

The proxy side of the [cache specification](HYBRID-CACHE.md) is in 0.2.0. These items are open:

1. **Client** (`ma-llm-generic-endpoint-plugin` in the plugins repo): land the client part on `main`. It covers the P1 fingerprint and `media_type` in `image_ref`, the P2 check, and P4.
2. **Verification:** the test with a real full and unmounted volume (`full_and_unmounted_volume`) runs only on macOS, and CI runs only on Linux. Linux has the same faults only as fault points. The two slow tests in `tests/e2e.rs` do not run in CI. Run them with `cargo test --test e2e -- --include-ignored`.
