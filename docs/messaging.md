# Messaging model

A **message** holds the accepted payload and metadata. A **delivery** records one target's progress processing that message. A **lease** is the temporary right to settle a delivery. SPOOL stores these separately, so a topic payload can be shared across independent deliveries.

## Routing resources

[`broker::resource`](../src/broker/resource.rs) models namespaced resource keys and subscription filters. [`broker::message`](../src/broker/message.rs) and [`broker::delivery`](../src/broker/delivery.rs) use distinct target types for publishing and consuming.

| Resource | Publish | Consume | Behavior |
| --- | --- | --- | --- |
| Queue | By queue name | By the same queue name | One delivery per accepted message. Workers on the queue compete for available deliveries. |
| Topic | By topic name | Through a named subscription | One delivery per matching subscription at the time of publish. |
| Subscription | Through its topic | By topic and subscription names | An independent backlog, retry cycle and lease history. |

For example, publish `orders.created` to an `orders` topic. An `email` subscription with the exact filter `orders.created` and an `audit` subscription with `orders.*` produce two deliveries of the same message. If `email` completes its delivery, `audit` can still retry its own. Creating a subscription later changes routing for future publications.

A subscription accepts 1–32 unique filters of up to 128 bytes each. An exact filter matches one subject. The terminal suffix `.*` matches one or more additional segments after the prefix, so `orders.*` matches `orders.created.eu` and `orders.created`. A standalone `*` matches any valid subject. Multiple matching filters on a subscription still produce a single delivery. Publishing to a topic with zero matching subscriptions returns `no_matching_subscriptions`.

## Message fields

[`broker::message`](../src/broker/message.rs) validates domain values for both incoming and reconstructed messages.

| Field | Constraints and use |
| --- | --- |
| Namespace and resource names | 1–64 ASCII bytes. Start with a lowercase letter. Remaining characters can be lowercase letters, digits, dot, underscore or hyphen. Dot-separated segments must be nonempty. |
| Subject | Up to 128 ASCII bytes. Each nonempty dot-separated segment uses letters, digits, underscore or hyphen. Matching is case-sensitive. |
| Content type | Valid MIME media type. For example, `application/json` or `application/octet-stream`. |
| Payload | 0–256 KiB of bytes. HTTP represents it as padded standard Base64. |
| Headers | Up to 32 pairs, with a combined name and value budget of 8 KiB. Names use lowercase letters, digits, underscore or hyphen and are 1–64 bytes. Values are up to 1,024 bytes with no control characters. Duplicate names and reserved `authorization`, `cookie`, `set-cookie`, `traceparent` and `tracestate` names are rejected. |
| Correlation ID | Optional 1–128 printable ASCII bytes. Use it to correlate a message with an application operation. |
| Deduplication key | Optional 1–128 ASCII letters, digits, dots, underscores or hyphens. Reuse it for retries of one logical publish. |
| Ordering key | Optional 1–128 visible ASCII bytes (no spaces), case-sensitive. Accepted on queues and topics. |
| Scheduled delivery | Optional Unix timestamp in milliseconds. A new message can be scheduled in the next 30 days. |
| Time to live | Optional 1,000–604,800,000 milliseconds. It starts at the scheduled time or at acceptance for immediate messages. |

The name `spool-deduplication-key` is reserved for AMQP protocol metadata. Use the dedicated deduplication field when publishing over HTTP or through an SDK.

A received message has the original publish target, payload, headers and acceptance time. Identifiers are positive decimal strings in the HTTP API. The delivery ID is independent of the message ID.

## Publishing and deduplication

[`broker::publish`](../src/broker/publish.rs) models the publish outcome and receipt. The store commits the message, fan-out and any deduplication link together. A fresh publish returns `created`. A replay under the same namespace, target kind, target name and key returns `existing` with the original ID, acceptance time and delivery count if the content matches.

Content comparison includes subject, MIME type, payload bytes, headers, correlation ID, ordering key, TTL and the scheduled time. A different value under the same key returns `deduplication_conflict`. Replaying an accepted message preserves its original expiry and fan-out. Assign a new key to intentional new work.

An application can lose the response after the broker commits a publish. A producer with a deduplication key can repeat the identical operation to recover the receipt. An outbox can persist the payload and key together with the producer's business transaction.

## Ordering in queues and subscriptions

Set the same `orderingKey` on related messages when publishing to a queue or topic. The broker orders deliveries by acceptance within each queue or subscription. Only matching subscriptions receive a delivery. Each advances independently, even when several share a topic, key and consumer application. Omit the key for normal concurrent processing.

For example, publish `orders.created` and then `orders.paid` to the topic `orders`, both with `order:42`. If `audit` is retrying the first event, its second delivery waits. Once `billing` completes its own first delivery, it can receive the second event immediately. A subscription matching only `orders.paid` can receive that event from the outset. Both subscriptions and queues can lease work for `order:43` in parallel.

The first pending delivery for a key holds its place through a scheduled wait, retry backoff, release, lease expiry or broker restart. Completion or dead-lettering (including TTL expiry) advances the sequence on that target. A follower's own TTL can expire while it waits. Redrive appends a new delivery with the same ordering key to the original queue or subscription only. Use a distinct deduplication key per logical message. Changing the ordering key on a deduplicated replay is a conflict.

The guarantee is **one valid lease per key per queue or subscription** in a namespace. A disconnected handler may continue after its lease expires. SPOOL rejects stale settlements. Stop work on lease loss, keep side effects idempotent and complete only after the operation is durable.

## Schedule a delivery

The broker commits the message and its fan-out at publish time. The receipt confirms that storage commit. The first reservation can occur at or after the scheduled time. If the broker is offline when the schedule becomes due, the persisted delivery becomes available after restart, subject to its expiry. An accepted message can be replayed with the same schedule and deduplication key after its scheduled time has passed.

The schedule applies to the first delivery attempt. Each subsequent retry uses the regular backoff. A dead-letter redrive has immediate availability and a fresh TTL duration.

## Pause delivery

Pause a queue or a single subscription to stop new delivery leases. HTTP receives, AMQP links and webhook workers all observe the same target state. Publishing and topic fan-out continue. A topic can have both active and paused subscriptions. An empty HTTP poll behaves normally, and a waiting consumer can receive as soon as the target resumes and has eligible work.

Schedule, retry and TTL timers measure active time for each target. They freeze during a pause, even for leased deliveries. Publishing a scheduled message to a paused target preserves the interval from acceptance to the requested schedule. TTL starts at the original scheduled time or at acceptance for immediate messages. Waiting for an ordering key does not suspend TTL. The original message timestamps and deduplication receipt still describe the publish.

Existing leases keep their wall-clock deadline. A consumer can complete, renew, abandon or explicitly dead-letter a delivery while its lease remains valid. An expired lease can return to the backlog while paused. A retryable failure during the pause starts its full retry wait after resume. Exhausted attempts still dead-letter, and TTL already due when the target paused remains due. Resume preserves the remaining times and works across broker restarts.

## Delivery lifecycle

[`broker::delivery`](../src/broker/delivery.rs) models delivery targets, IDs, canonical UUIDv4 lease tokens, leased payloads and dead letters. [`broker::retry`](../src/broker/retry.rs) computes the next availability time or terminal reason.

```mermaid
stateDiagram-v2
    [*] --> Available: publish committed
    Available --> Leased: receive reserves
    Leased --> Leased: renew
    Leased --> Completed: complete
    Leased --> Available: abandon or expiry with retry delay
    Available --> DeadLettered: TTL or exhausted attempts
    Leased --> DeadLettered: explicit rejection, TTL or final failed attempt
```

- **Receive** reserves up to the requested number of available deliveries and increments each attempt counter. The broker issues a new lease token per reservation. A lease is up to 30 seconds and is clipped by message expiry. The long poll can return an empty batch.
- **Complete** confirms processing and clears the token and owner. Completed deliveries cannot be received again. Batch complete commits the valid entries together and reports individual lost leases in the input order.
- **Renew** retains the token and extends eligibility to settle, subject to the 30-second window measured from renewal and to the message's expiry.
- **Abandon** ends the current lease and schedules retry or terminal failure. When a lease expires, the retry delay is measured from the lease expiry. For explicit abandon it is measured from the failure operation.
- **Dead-letter** ends the current attempt immediately with reason `consumer_rejected`, even on the first attempt. Only the leased delivery moves to dead letters. Other subscriptions to the same topic keep their independent state. An operator can [redrive the delivery](admin.md#delivery-history) after fixing the underlying problem.
- **Retry** follows the [policy saved with the delivery](#retry-policies). Failure on the last allowed attempt sends the delivery to dead letters with reason `max_attempts`. TTL wins when it is reached during recovery and produces `ttl_expired`.

Recovery is scoped to the target and happens as part of the store's receive path. An expired lease can therefore still appear in the persisted leased count before recovery. Within a target, available deliveries are selected by availability time and then delivery ID. Retry and competing workers can change completion order.

SPOOL supports at-least-once processing within the broker's lease, retry and TTL rules. A consumer that writes to another system should use an inbox or other idempotent write keyed by the delivery or a stable business ID. If completion returns an unknown outcome, the handler may run again. [Crash and recovery behavior](storage.md#durability-and-crash-recovery)

## Retry policies

A queue or subscription owns its retry policy. For example, an email service can wait for its provider to recover while a subscription storing the same event locally retries quickly. The default allows five attempts with waits of 1, 2, 4 and 8 seconds.

| Setting | Range | Default |
| --- | --- | --- |
| Initial delay | 1 second to 24 hours, whole milliseconds | 1 second |
| Multiplier | 1 to 10, at most one decimal place | 2 |
| Maximum delay | Initial delay to 24 hours | 8 seconds |
| Attempts including the first | 1 to 10 | 5 |

After failed attempt `n`, the broker waits `min(maxDelayMs, initialDelayMs × multiplier^(n−1))`. It rounds once to the nearest millisecond, with ties rounded up. A multiplier of 1 gives a fixed delay. One attempt disables retries. The 24-hour limit applies to each wait. The sum of waits excludes processing, leases and pauses. TTL can expire first.

Each new delivery stores its own settings in the publish transaction, even if scheduled or paused. A topic can therefore have a different schedule for every matching subscription. Changing or resetting a policy leaves the backlog, active leases, pending retries and dead letters unchanged. Repeating a deduplicated publish returns the original receipt. Redrive creates a delivery under the current target policy.

HTTP Abandon, AMQP Rejected, webhook failures and lease expiry use the same policy. AMQP Released returns the attempt for reuse. SDK retries for communication failures are separate. Use the [console](admin.md#retry-policies), [management API](http-api.md#retry-policies) or [control socket](operations.md#configure-retries) to change a policy.
