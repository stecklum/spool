# Testing and release verification

Use the Rust toolchain selected by [`rust-toolchain.toml`](../rust-toolchain.toml) and the .NET SDK selected by [`global.json`](../global.json). [`Spool.slnx`](../Spool.slnx) opens the SDK and its test project.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
dotnet test Spool.slnx --configuration Release
```

The test fixtures use temporary SQLite databases, deterministic clocks, loopback listeners and in-memory telemetry. [`test_support`](../src/test_support.rs) and [`test_support::server`](../src/test_support/server.rs) provide the local server and shutdown harness. The HTTP and .NET tests share a [broker error fixture](../tests/fixtures/broker_v1_errors.json) for the versioned error contract. SDK tests cover response validation, retry outcomes, lease deadlines, credential caching, consumer drain and dependency injection.

## Process crash and restore tests

[`broker::crash_support`](../src/broker/crash_support.rs) starts a separate test child, passes a test-only checkpoint configuration, and waits for a flushed checkpoint signal. The parent then kills and reaps that child. A bounded wait and cleanup guard prevent failed cases from leaving orphaned children. Checkpoints exist only in test builds.

The crash tests cover incomplete fan-out, a committed publish whose response was lost, persisted leases, batch completion, grouped publishing, migration, and a forced restart of the release broker. They reopen the database without removing its WAL, check integrity and foreign keys, and assert delivery, credential and deduplication invariants. The backup test also exercises a live SQLite CLI backup and restore, including lease recovery and API-key revocation as of the backup point.

```sh
cargo build --release --locked
cargo test --release --locked crash_parent_ -- --ignored --test-threads=1
cargo test --release --locked broker_backup_can_be_restored_consistently -- --ignored
```

The backup test requires `sqlite3`. On Linux or macOS, set `SPOOL_INTEGRATION_BINARY` to the absolute path of the compiled broker and run the SDK test project to include its real broker lifecycle test. These checks cover process crashes and recovery from persisted data.

## Release verification

The [CI workflow](../.github/workflows/ci.yml) runs Rust checks and the SDK suite. The [release workflow](../.github/workflows/release.yml) verifies matching broker and SDK versions, builds native Linux amd64 and arm64 images, runs crash and backup tests, tests the restored SDK package against the release broker, and checks container readiness and graceful shutdown. The default `publish=false` builds and verifies the candidate artifacts.

A publication run uses a matching `v<version>` tag on the public repository's default-branch history and requires the `release` environment. That job uses Docker Hub credentials and NuGet.org Trusted Publishing. It publishes the tested image index and SDK package, verifies their public availability, and records the image digest and package checksum in the GitHub release. The product artifacts are the container image and the NuGet package.
