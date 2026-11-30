# Crash consistency

SPOOL acknowledges durable operations after their SQLite transaction commits. After an abrupt process termination, committed writes survive and incomplete transactions roll back when SQLite recovers the WAL. Preserve the entire database directory, including SQLite sidecar files, during recovery.

A lost response can leave the client unsure whether an operation committed. Retry a deduplicated publish with the same key and identical data. Receive, renew and settlement can require reconciliation or redelivery after a lost response. Consumers should make business side effects idempotent.

## Run the crash tests

```sh
cargo build --release --locked
cargo test --release --locked crash_parent_ -- --ignored --nocapture --test-threads=1
```

The tests use isolated SQLite databases and child processes. They interrupt publish before and after commit, exercise batch settlement and lease recovery, and check migration and transaction atomicity. A separate smoke test restarts the release binary after abrupt termination and checks acknowledged messages, settlements, leases and key revocation. Test checkpoints are available only in the test build.

Each scenario checks SQLite integrity, foreign keys and broker invariants after re-opening the database. These checks cover process failure and lost responses. Hardware and power failure durability also depends on the storage system honoring SQLite's sync requests.
