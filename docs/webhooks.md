# Webhook delivery

The broker can act as a consumer for one existing queue or topic subscription and deliver each leased message as an HTTP POST. For example, publish `orders.created` to an `orders` topic and bind the webhook to its `audit` subscription. Other subscriptions still maintain their own independent deliveries.

## Configuration

Create the target first. Set all three environment variables and restart the broker.

```dotenv
SPOOL_WEBHOOK_NAMESPACE=demo
SPOOL_WEBHOOK_TARGET=subscription:orders/audit
SPOOL_WEBHOOK_URL=https://audit.example.org/events
```

For a queue use `SPOOL_WEBHOOK_TARGET=queue:jobs`. The endpoint must be an HTTP(S) URL with a host and without user credentials or a fragment. Control this configuration as an operator and use HTTPS for remote receivers. An SDK consumer attached to the same target competes with the webhook worker for leases.

## Consumer and settlement

[`broker::webhook`](../src/broker/webhook.rs) leases up to four deliveries in a batch with a one-second receive wait. It attempts the batch concurrently. A request has an upper budget of five seconds with at least 250 ms reserved for settlement within the current lease. If the remaining lease is already too short, the worker leaves it for normal recovery.

An HTTP 2xx response causes Complete. Other responses, transport failures and timeouts cause Abandon. The broker owns retry backoff, TTL and dead lettering. A successful receiver response can still be followed by a lost lease or a broker crash. Make the receiver's side effects idempotent and return 2xx after it has accepted responsibility for the event.

The worker finishes its active batch on graceful shutdown and stops receiving new deliveries. It records attempt outcomes as telemetry and treats a lost lease as recoverable.

Pausing the target stops the adapter from leasing fresh work. Requests already in flight can finish under their existing leases. The adapter can resume delivery when the target is active again. [Delivery pause behavior](messaging.md#pause-delivery)

## Outbound HTTP contract

[`webhook::transport`](../src/broker/webhook/transport.rs) sends the original payload bytes in the POST body, with the original content type. It forwards W3C trace context when available. It disables HTTP redirects, automatic transport retries and environment-proxy discovery.

| Header | Value |
| --- | --- |
| `Content-Type` | Original message content type |
| `Spool-Namespace` | Namespace of the delivery |
| `Spool-Message-Id` | Original decimal message ID |
| `Spool-Delivery-Id` | Decimal delivery ID |
| `Spool-Subject` | Original subject |
| `Spool-Attempt` | Current delivery attempt |
| `Idempotency-Key` | `spool:<namespace>:<delivery-id>`, stable across attempts for the same delivery |

The receiver can store the idempotency key alongside its business write. If several independent brokers deliver to the same receiver, scope those keys by broker identity. [Restores and ID reuse](operations.md#backup-and-restore)
