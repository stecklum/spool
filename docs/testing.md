# Testing and release verification

Use the Rust toolchain selected by [`rust-toolchain.toml`](../rust-toolchain.toml) and the .NET SDK selected by [`global.json`](../global.json). [`Spool.slnx`](../Spool.slnx) opens both SDK projects and their shared tests.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
dotnet test Spool.slnx --configuration Release
```

The test fixtures use temporary SQLite databases, deterministic clocks, loopback listeners and in-memory telemetry. [`test_support`](../src/test_support.rs) and [`test_support::server`](../src/test_support/server.rs) provide the local server and shutdown harness. The HTTP and .NET tests share a [broker error fixture](../tests/fixtures/broker_v1_errors.json) for the versioned error contract. SDK tests cover response validation, retry outcomes, lease deadlines, credential caching, consumer drain and dependency injection.

## Process crash and restore tests

[`broker::crash_support`](../src/broker/crash_support.rs) starts a separate test child, passes a test-only checkpoint configuration, and waits for a flushed checkpoint signal. The parent then kills and reaps that child. A bounded wait and cleanup guard prevent failed cases from leaving orphaned children. Checkpoints exist only in test builds.

The crash tests cover incomplete fan-out, a committed publish whose response was lost, persisted leases, batch completion, grouped publishing, migration, and a forced restart of the release broker. They reopen the database without removing its WAL, check integrity and foreign keys, and assert delivery, credential and deduplication invariants. The backup test starts the broker with a schema-23 fixture and an operator index on message subjects. It checks that startup upgrades the database and that the index survives the backup and restore. It exercises live `spoolctl backup create` and `verify` commands and an isolated restore, including topic fan-out, deduplication, lease recovery and API-key revocation as of the backup point.

```sh
cargo build --release --locked
cargo test --release --locked crash_parent_ -- --ignored --test-threads=1
cargo test --release --locked broker_backup_can_be_restored_consistently -- --ignored
```

Build the matching `spoolctl` first for the ignored restore test. Run `cargo test --locked --test backup` for standalone CLI checks under concurrent WAL writes and failure cases. Neither backup test needs `sqlite3`. On Linux or macOS, set `SPOOL_INTEGRATION_BINARY` to the absolute path of the compiled broker and run the SDK test project to include its real broker lifecycle test. These checks cover process crashes and recovery from persisted data.

The [AMQP interoperability test](../sdk/dotnet/Spool.Client.Tests/AmqpIntegrationTests.cs) uses both SDKs, a raw AMQPNetLite client over TLS, and `sqlite3` to check a shared broker. Enable it by building with `cargo build --locked --features amqp` and setting `SPOOL_AMQP_INTEGRATION_BINARY` to the absolute path of that binary. Build `spoolctl` into the same directory.

The [WebSocket tests](../sdk/dotnet/Spool.Client.Tests/WebSocketIntegrationTests.cs) use the same AMQP binary. A loopback TLS proxy forwards upgrades and HTTPS control requests to a real broker. The suite checks a WebSocket-only deployment, the shared handshake budget, upgrade rejection and the closing handshake. It also exercises HTTP 403 during startup and reconnection, bounded retries across mixed failures, shutdown during backoff and confirmed deliveries before and after a dropped connection. One test stops forwarding traffic on an open connection and waits for the worker to reconnect and settle the next delivery. Allow up to 90 seconds for that test.

```sh
cargo build --locked --features amqp
SPOOL_AMQP_INTEGRATION_BINARY="$PWD/target/debug/spool" \
  dotnet test sdk/dotnet/Spool.Client.Tests --configuration Release --filter FullyQualifiedName~WebSocket
```

## Release verification

The [CI workflow](../.github/workflows/ci.yml) runs Rust, SDK, console, crash and backup checks on pull requests and pushes to the default branch. The [release workflow](../.github/workflows/release.yml) verifies the tagged version, builds native Linux amd64 and arm64 images, and packs `Spool.Client` once. Each platform tests the same package against the release broker, then verifies authenticated HTTP and AMQPS messaging against the final image. The container check confirms graceful shutdown and persisted settlements. Publication verifies that the package SHA-256 matches the one recorded by both platform jobs.

To publish artifacts, open **Releases → Draft a new release** on GitHub. Under **Choose a tag**, create `v<version>` and select the commit on the default branch that declares this version for the broker and `Spool.Client`. If the matching tag already exists, confirm that it points to that commit before selecting it. Mark `-rc.N` versions as pre-releases and choose **Publish release** to start the workflow.

The workflow uses the GitHub `release.published` event for both regular releases and pre-releases. The `release` environment provides Docker Hub credentials and NuGet.org Trusted Publishing. The workflow publishes `Spool.Client` for HTTP and AMQP. After public verification, it adds the image digest and package checksums to the existing release notes and derives the pre-release setting from the version. The artifact links are ready to use when verification passes.

NuGet.org [Trusted Publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing) must permit new versions of `Spool.Client` from repository `stecklum/spool`, workflow `release.yml`, and environment `release`.

To build and verify candidates without publishing, open **Actions → Release → Run workflow** and select the default branch. To resume an incomplete publication, open the original run started by the GitHub release and choose **Re-run failed jobs**. This reuses the candidate artifacts from the same run if their jobs succeeded. Publication stops if an existing registry tag or package differs from the verified artifact.
