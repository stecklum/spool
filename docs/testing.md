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

The crash tests cover incomplete fan-out, a committed publish whose response was lost, persisted leases, batch completion, grouped publishing, migration, and a forced restart of the release broker. They reopen the database without removing its WAL, check integrity and foreign keys, and assert delivery, credential and deduplication invariants. The backup test also exercises a live SQLite CLI backup and restore, including lease recovery and API-key revocation as of the backup point.

```sh
cargo build --release --locked
cargo test --release --locked crash_parent_ -- --ignored --test-threads=1
cargo test --release --locked broker_backup_can_be_restored_consistently -- --ignored
```

The backup test uses the `sqlite3` CLI provided by the hosted Ubuntu runner. For a local run, ensure it is on `PATH`. On Linux or macOS, set `SPOOL_INTEGRATION_BINARY` to the absolute path of the compiled broker and run the SDK test project to include its real broker lifecycle test. These checks cover process crashes and recovery from persisted data.

The [AMQP interoperability test](../sdk/dotnet/Spool.Client.Tests/AmqpIntegrationTests.cs) uses both SDKs, a raw AMQPNetLite client over TLS, and `sqlite3` to check a shared broker. Enable it by building with `cargo build --locked --features experimental-amqp` and setting `SPOOL_AMQP_INTEGRATION_BINARY` to the absolute path of that binary. Build `spoolctl` into the same directory.

## Release verification

The [CI workflow](../.github/workflows/ci.yml) runs Rust, SDK, console, crash and backup checks on pull requests and pushes to the default branch. The [release workflow](../.github/workflows/release.yml) verifies the tagged version, builds native Linux amd64 and arm64 images, tests both SDK packages against the AMQP-enabled release broker, and checks container readiness and graceful shutdown. It uses the hosted runner's `sqlite3` to check the container database schema.

To publish artifacts, open **Releases → Draft a new release** on GitHub. Under **Choose a tag**, create `v<version>` and select the commit on the default branch that declares this version for the broker and both SDK packages. If the matching tag already exists, confirm that it points to that commit before selecting it. Mark `-rc.N` versions as pre-releases and choose **Publish release** to start the workflow.

The workflow uses the GitHub `release.published` event for both regular releases and pre-releases. The `release` environment provides Docker Hub credentials and NuGet.org Trusted Publishing. The workflow publishes `Spool.Client` and `Spool.Client.Amqp` at the same version. After public verification, it adds the image digest and package checksums to the existing release notes and derives the pre-release setting from the version. The artifact links are ready to use when verification passes.

Before the first AMQP package publication, ensure the NuGet.org Trusted Publishing policy covers both package IDs. Under [Trusted Publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing), use repository owner `stecklum`, repository `spool`, workflow `release.yml`, environment `release`, and the pattern `Spool.Client*`. Select **Push new packages and package versions** for the first publication. After both packages exist, **Push only new package versions** is sufficient.

To resume a failed publication with the current workflow, open **Actions → Release → Run workflow**, select the default branch, and enter the existing published release tag in `release_tag`. The workflow builds from the tag's commit and updates that same release. Leave `release_tag` empty to build and verify candidates without publishing them.
