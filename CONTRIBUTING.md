# Contributing to SPOOL

Bug reports, documentation fixes, tests, and focused changes are welcome. Read the [documentation index](docs/README.md) to find the relevant component and follow the [code of conduct](CODE_OF_CONDUCT.md).

## Report an issue

Choose a [bug report or feature request](https://github.com/stecklum/spool/issues/new/choose). For a bug, include the affected version and a small reproduction with the expected and actual behavior. For larger changes, open a feature request to discuss the use case and proposal before investing in an implementation.

Use the [security policy](SECURITY.md) for suspected vulnerabilities and the [accessibility statement](ACCESSIBILITY.md) for guidance on reporting barriers.

## Build and test

Use the Rust toolchain from [rust-toolchain.toml](rust-toolchain.toml), the .NET SDK from [global.json](global.json), and Node.js 24 for the console. Run the checks for the areas you change.

### Broker

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

For AMQP changes, also run the Rust tests and Clippy with `--features experimental-amqp`. See [testing and release verification](docs/testing.md) for crash, backup, and protocol integration checks.

### .NET SDK

```sh
dotnet test Spool.slnx --configuration Release
```

The [testing guide](docs/testing.md) explains how to run the SDK's HTTP and AMQP tests against a local broker.

### Broker console

```sh
cargo build --locked
cd web
npm ci
npx playwright install chromium
npm run build
npm test
```

## Submit a pull request

Create a branch from `master`. Keep the change focused, describe the behavior it affects, and include the verification you ran. Update the relevant documentation when you change an API, SDK, configuration option, or operating procedure.

SPOOL is distributed under the [MIT license](LICENSE).
