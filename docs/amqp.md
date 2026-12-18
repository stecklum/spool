# AMQP 1.0

SPOOL can expose its queues and subscriptions to AMQP 1.0 clients over a dedicated TLS listener. HTTP and AMQP use the same persistent messages, policies, and delivery state. A worker can consume over AMQP a message published over HTTP, or the other way round.

.NET applications use [Spool.Client](dotnet-sdk.md#select-the-transport) for either HTTP or AMQPS. The SDK uses the broker's HTTP data listener for authenticated receipt reads and lease settlement over AMQP. The sections below describe the AMQP 1.0 wire contract for other clients.

## Enable the listener

Use a container image built with AMQP support, or build from source with `cargo build --release --locked --features amqp`. Set `SPOOL_AUTH_CONFIG` to an [access configuration](auth-profiles.md) and add the optional block below.

```toml
[amqp]
bind_addr = "127.0.0.1:5671"
tls_cert_file = "/etc/spool/tls/fullchain.pem"
tls_key_file = "/run/secrets/spool-amqp-key.pem"
```

The bind address defaults to `127.0.0.1:5671`. The two PEM paths must be absolute inside the broker. The broker reads them at startup. Mount both files read-only, allow the broker user to read the private key, and restart to load a renewed certificate. Deploy a certificate whose subject alternative name matches the hostname used by clients. Configure clients to validate the certificate against their normal trust store or a trusted private CA.

For container networking, bind AMQP to `0.0.0.0:5671` inside the container and set `SPOOL_ALLOW_REMOTE_BIND=1`. Publish TCP port 5671 only on the host interface or private network intended for clients. You can connect directly or use a TCP proxy with TLS passthrough. An HTTP reverse proxy does not carry this protocol. Leaving out the block disables the listener.

## Connect an application

| Setting | Value |
| --- | --- |
| Endpoint | `amqps://broker.example.net:5671` |
| SASL mechanism | `PLAIN`, inside TLS |
| Username | `spool` |
| Password | SPOOL application API key or an OAuth2 access token for the configured **data** audience |
| Sender link target | `queue:jobs` or `topic:orders` |
| Receiver link source | `queue:jobs` or `subscription:orders/audit` |

Provide credentials through client options instead of embedding them in the URL. The broker derives the namespace and application from the credential. Link addresses name resources in that namespace. Define resources and grant publish or consume permissions through the existing control socket or federated management API. The listener accepts no AMQP management commands.

Issuing an API key or adding an OAuth2 binding works the same as for HTTP. Changing the access policy closes active AMQP connections. Credential expiry also closes the connection, and the broker checks for API key revocation on every storage operation. For OAuth2, obtain a fresh access token before reconnecting. Management credentials are scoped to the management listener.

SASL `auth` indicates rejected credentials. SASL `sys-temp` indicates a temporary problem such as an unavailable identity provider or storage worker, an unapplied policy, or rate limiting. Spool.Client workers reconnect with backoff after `sys-temp` and fetch credentials for each attempt. Fix rejected or expired credentials before restarting a worker that stopped with an authentication error.

## .NET client

Install `Spool.Client` for .NET 10 and configure the AMQP transport in the [worker example](dotnet-sdk.md#run-the-example). Use a trusted certificate for the AMQPS origin.

## Publish and consume

1. Attach a sender link to `queue:jobs` and send an unsettled message with a binary AMQP `Data` body. Wait for the broker's `Accepted` disposition before treating the publish as durable.
2. On a connection with consume permission, attach a receiver link to `queue:jobs` and grant credit.
3. Process the delivery and send `Accepted` to complete it. Use idempotent handlers to account for possible redelivery after a lost connection.

| Sender field | SPOOL mapping |
| --- | --- |
| One binary `Data` section | Payload, up to 256 KiB |
| `properties.subject` | Topic routing subject. Defaults to `message` for queues. |
| `properties.content-type` | MIME type. Defaults to `application/octet-stream`. |
| String `properties.correlation-id` | Correlation ID |
| String application properties | SPOOL message headers |
| String `spool-deduplication-key` application property | Optional publish deduplication key |
| Symbol `x-opt-spool-ordering-key` message annotation | Optional AMQP string on queue and topic publishes for [ordering per queue or subscription](messaging.md#ordering-in-queues-and-subscriptions). Received messages include the key when set. Invalid keys return `amqp:invalid-field`. |
| Symbol `x-opt-spool-scheduled-at` message annotation | Optional UTC Unix timestamp in milliseconds, encoded as an AMQP signed `long`. A new schedule must be within the next 30 days. Invalid schedules return `amqp:invalid-field`. |
| `header.ttl` | TTL in milliseconds, between 1 second and 7 days. TTL starts at the scheduled time or at acceptance for immediate messages. Publishes with `properties.absolute-expiry-time` are rejected. |

The sender link determines the destination. An `Accepted` disposition for a scheduled message confirms storage. The broker supplies the first delivery when its schedule is due. Receive transfers include the SPOOL message ID as an AMQP unsigned long, the payload, subject, content type, correlation ID, and application headers. The delivery header marks the message as durable and reports prior attempts in `delivery-count`. Use a stable deduplication key and the same publish contents when retrying after an unknown publish outcome.

| Consumer disposition | SPOOL action |
| --- | --- |
| `Accepted` | Complete the persisted lease. |
| `Rejected` | Abandon via the existing retry and dead-letter policy. |
| `Released` | Return the delivery immediately and give back the reserved attempt. |
| Connection or link lost before settlement | Keep the lease until normal expiry and recovery. |

AMQP uses receiver settlement mode `First`. A local consumer acknowledgement can still be followed by redelivery if the connection drops before settlement commits. The standard SPOOL lease duration is 30 seconds.

The [.NET handler](dotnet-sdk.md#handler-processing-and-settlement) can skip retries with `await context.DeadLetterAsync(ct)`. The SDK sends this settlement through the paired authenticated HTTP endpoint and waits for confirmation. A native AMQP `Rejected` disposition continues to use the target's retry policy.

The broker checks the encoded message against the receiver link's advertised size limit before reserving it. Use a receiver with a larger limit if the broker closes a link with `amqp:link:message-size-exceeded`. Another receiver can still consume the message on its original attempt.

With drain credit, the broker sends available messages before returning unused credit. When a drain has credit for several messages, settle each delivery as it arrives to progress the drain.

A paused queue or subscription stops granting new AMQP deliveries. A draining link can return unused credit. A link waiting with credit can receive again after the target resumes. Existing leases can still be settled before their deadlines. [Delivery pause behavior](messaging.md#pause-delivery)

## Limits and supported scope

The supported AMQP 1.0 profile uses static links, transfer format 0, and a single binary data section. It excludes AMQP 0-9-1, AMQP transactions, dynamic nodes, link resumption, client-side filters, AMQP lease renewal, and Azure Service Bus APIs or CBS. Queue and subscription configuration, inspection, and redrive use SPOOL's existing administration surfaces.

The listener admits up to 32 simultaneous connections, with eight concurrent handshakes and a ten-second handshake deadline. Each connection supports up to four sessions and eight links. The frame limit is 64 KiB and the reassembly limit is 272 KiB. At most one outbound delivery per link is unsettled. The AMQP listener has a shared budget of 25 storage operations per second with a burst of 25, in addition to the broker's shared global and per-application limits.

An attached AMQP receiver uses one of the application's two consumer slots until its link closes. HTTP receives use the same slots while the request runs.

The broker reserves capacity for settlement when it admits a receive. An empty receive returns the unused settlement capacity and waits for storage activity, flow changes, or the next scheduled delivery.

Use the HTTP listener for `/livez` and `/readyz`. Check the AMQP application path with an authenticated publish and consume on a dedicated queue, including settlement. For SDK clients this also checks that the AMQP and HTTP data endpoints route to the same broker.

The AMQP listener exports these OpenTelemetry instruments alongside storage and messaging metrics.

| Metric | What it measures |
| --- | --- |
| `spool.broker.amqp.connections.current` | Gauge for authenticated connections currently open |
| `spool.broker.amqp.connections.active` | UpDownCounter for authenticated connections entering and leaving |
| `spool.broker.amqp.handshakes` | Handshakes grouped by outcome and reason |
| `spool.broker.amqp.connections.refused` | Incoming sockets closed before negotiation because the connection or handshake limit was reached |
| `spool.broker.amqp.publish.outcomes` | Publish transfers grouped by accepted, rejected or unknown commit outcome |

Use handshake outcome and refusal metrics to distinguish credential rejections from capacity and transport issues. Operational warnings are grouped by reason. Use `RUST_LOG=spool=info,spool::broker::amqp=debug` to investigate expiry or policy-driven connection closes. Broker diagnostics omit raw protocol frames and credentials.
