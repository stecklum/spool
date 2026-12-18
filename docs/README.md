# SPOOL documentation

## Start here

| Task | Guide |
| --- | --- |
| Run a local broker and process a job | [Quickstart](quickstart.md) |
| Connect an AMQP 1.0 client | [AMQP](amqp.md) |
| Set up a volume, credentials, or a reverse proxy | [Configuration](configuration.md) |
| Configure separate workload, operator and local control access | [Authentication profiles](auth-profiles.md) |
| Integrate a service over HTTP | [HTTP API v1](http-api.md) |
| Integrate a .NET service or worker | [.NET SDK](dotnet-sdk.md) |
| Design an SDK for another language | [SDK conventions](sdk-conventions.md) |
| Administer a broker and inspect messages and live signals | [Broker console](admin.md) |
| Monitor a broker, prune history, or restore a backup | [Operations](operations.md) |

## How the components fit together

```mermaid
flowchart LR
    Client["Application, HTTP or .NET SDK"] --> API["HTTP API v1"]
    API --> Security["Authentication and authorization"]
    API --> Actor["Storage actor"]
    Actor --> Store["SQLite store (WAL / FULL)"]
    Webhook["Optional webhook worker"] --> Actor
    Webhook --> Receiver["HTTP receiver"]
    Store -. "read-only sampling" .-> Stats["Target statistics"]
    API -.-> Telemetry["Optional OTLP exports"]
    Actor -.-> Telemetry
```

The HTTP layer owns request validation and admission. The store owns transitions that must survive a process restart. The actor moves synchronous SQLite work to a dedicated thread and returns committed results. Optional listeners, health checks, and telemetry are coordinated by the runtime. An accepted message can be delivered again until its lease is successfully settled or its retry policy reaches a terminal state.

## Broker module index

| Source module | Responsibility and reference |
| --- | --- |
| [`main`](../src/main.rs), [`lib`](../src/lib.rs), [`broker`](../src/broker/mod.rs) | [Process entry points and module boundaries](runtime.md#process-entry-points) |
| [`config`](../src/config.rs), [`config::broker`](../src/config/broker.rs) | [Environment variables and startup validation](configuration.md#broker-settings) |
| [`broker::amqp`](../src/broker/amqp.rs) | [TLS and WebSocket endpoints, link permissions and settlement](amqp.md) |
| [`broker::runtime`](../src/broker/runtime.rs) | [Startup, task supervision and shutdown](runtime.md) |
| [`broker::health`](../src/broker/health.rs) | [Storage-backed readiness](runtime.md#health-and-readiness) |
| [`broker::api`](../src/broker/api.rs) | [Routes, admission limits and HTTP contract](http-api.md) |
| [`api::authentication`](../src/broker/api/authentication.rs) | [Bearer credential dispatch](security.md#credential-dispatch) |
| [`api::dto`](../src/broker/api/dto.rs), [`api::error`](../src/broker/api/error.rs) | [Wire values and error mappings](http-api.md#wire-conventions) |
| [`broker::admin`](../src/broker/admin/mod.rs) | [Browser sessions, content inspection, configuration and live telemetry](admin.md) |
| [`broker::message`](../src/broker/message.rs) | [Payload and metadata validation](messaging.md#message-fields) |
| [`broker::resource`](../src/broker/resource.rs) | [Namespace, queue, topic and subscription routing](messaging.md#routing-resources) |
| [`broker::publish`](../src/broker/publish.rs) | [Publish receipts and replay semantics](messaging.md#publishing-and-deduplication) |
| [`broker::delivery`](../src/broker/delivery.rs), [`broker::retry`](../src/broker/retry.rs) | [Lease settlement and retries](messaging.md#delivery-lifecycle) |
| [`broker::security`](../src/broker/security.rs), [`security::authorization`](../src/broker/security/authorization.rs) | [Application keys, credentials and resource permissions](security.md) |
| [`security::oauth2`](../src/broker/security/oauth2.rs), [`oauth2::config`](../src/broker/security/oauth2/config.rs), [`oauth2::jwks`](../src/broker/security/oauth2/jwks.rs) | [Token verification, configuration and signing-key cache](security.md#oauth2-verification) |
| [`security::rate_limit`](../src/broker/security/rate_limit.rs) | [Rate and concurrency limits](security.md#admission-limits) |
| [`broker::store`](../src/broker/store.rs) | [SQLite persistence and submodule reference](storage.md) |
| [`broker::operations`](../src/broker/operations.rs), [`operations::monitoring`](../src/broker/operations/monitoring.rs) | [Statistics snapshots and monitoring targets](operations.md#target-statistics) |
| [`broker::metrics`](../src/broker/metrics.rs), [`telemetry`](../src/telemetry.rs) | [Signals, instrument names and metric interpretation](operations.md#telemetry-and-metrics) |
| [`broker::webhook`](../src/broker/webhook.rs), [`webhook::transport`](../src/broker/webhook/transport.rs) | [Webhook worker and outgoing HTTP](webhooks.md) |
| [`broker::crash_support`](../src/broker/crash_support.rs), [`test_support`](../src/test_support.rs), [`test_support::server`](../src/test_support/server.rs) | [Regression and process-recovery tests](testing.md) |

[Storage submodules](storage.md#storage-module-index) and [SDK modules](dotnet-sdk.md#sdk-module-index) have their own indexes. Source links describe the implementation. Applications integrate through the versioned HTTP API or the published .NET package.

[Back to SPOOL](../README.md)
