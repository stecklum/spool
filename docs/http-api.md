# HTTP API v1

The [HTTP router](../src/broker/api.rs) exposes unauthenticated health probes and Bearer-protected application and administration routes. For remote clients use HTTPS. The versioned API uses JSON request and response bodies. Pass `Content-Type: application/json` for JSON requests and `Authorization: Bearer <credential>` for protected operations.

The optional [AMQP WebSocket endpoint](amqp.md#amqp-over-secure-websockets) upgrades `GET /amqp` on the data listener. It uses binary AMQP 1.0 with SASL. The JSON conventions below apply to the versioned HTTP API.

## Wire conventions

[`api::dto`](../src/broker/api/dto.rs) maps incoming JSON to validated domain types and serializes broker outcomes. [`api::error`](../src/broker/api/error.rs) maps domain and storage failures to HTTP statuses with stable error codes.

- IDs such as `messageId` and `deliveryId` are positive decimal **strings**. Timestamp fields ending in `UnixMs` are Unix epoch milliseconds.
- Queue and topic publish targets use `{"kind":"queue","name":"jobs"}` or `{"kind":"topic","name":"orders"}`. Consumption accepts a queue or `{"kind":"subscription","topic":"orders","subscription":"audit"}`.
- Message payloads are bytes represented as padded standard Base64. Headers are arrays of name-value pairs, such as `[["source","report-api"]]`.
- The protected API sets `Cache-Control: no-store`. Keep authorization and lease tokens out of logs.
- The HTTP request body limit is 512 KiB, the decoded payload limit is 256 KiB, and the request-body read budget is five seconds. [Admission limits](security.md#admission-limits)

## Operational endpoints

The paths below are relative to `/v1/namespaces/{namespace}`. Use a credential authorized for the target.

| Method and path | Request | Success |
| --- | --- | --- |
| `POST /publish` | `target`, `subject`, `contentType`, `payloadBase64`. Optional `headers`, `correlationId`, `deduplicationKey`, `orderingKey`, `ttlMs` and `scheduledAtUnixMs`. | 201 `created` or 200 `existing`. Both include `messageId`, `acceptedAtUnixMs` and `deliveryCount`. |
| `POST /receive` | `target`, optional `limit` (1–16, default 1) and `waitMs` (0–30,000, default 0). | 200 with `deliveries`. Each item has `deliveryId`, `attemptCount`, `lease` and `message`. An empty result is `{"deliveries":[]}`. |
| `POST /deliveries/{id}/complete` | `{"leaseToken":"<token>"}` | 204 |
| `POST /deliveries/{id}/renew` | Same lease token body. | 200 with `token` and `expiresAtUnixMs`. |
| `POST /deliveries/{id}/abandon` | Same lease token body. | 204 |
| `POST /deliveries/{id}/dead-letter` | Same lease token body. Reject only this delivery and skip the remaining retries. | 204 |
| `POST /deliveries/complete-batch` | `{"settlements":[{"deliveryId":"42","leaseToken":"<token>"}]}`. Supply 1–16 unique delivery IDs. | 200 with `results` in input order. Each item contains `deliveryId` and status `completed` or `lease_lost`. |

A lost lease is a 409 for individual settlement. In a valid batch it is a per-item outcome, so a lost lease does not prevent other valid leases from committing. A storage error can abort the entire batch. [Lease and retry semantics](messaging.md#delivery-lifecycle)

Use `dead-letter` for a permanent error. The caller needs consume permission on the target and the current lease for that application. The broker records the fixed reason `consumer_rejected` and the settlement time on the current attempt. Send only the lease token. A second request after a successful settlement returns 409 `lease_lost`. If the response was lost, inspect the delivery history to determine the outcome.

Set `"orderingKey": "order:42"` on related queue or topic messages for [sequential leasing](messaging.md#ordering-in-queues-and-subscriptions). Each matching subscription advances independently. Received messages include the key when set. Invalid keys return HTTP 400.

Set `scheduledAtUnixMs` to an integer UTC Unix timestamp in milliseconds to delay the first reservation. New scheduled messages must be in the next 30 days according to the broker clock. Out-of-range timestamps return HTTP 400 with `invalid_schedule`. `ttlMs` starts at the scheduled time. Keep `scheduledAtUnixMs` unchanged when retrying a deduplicated publish.

## Example queue lifecycle

1. Send this body to `POST /v1/namespaces/demo/publish`. The payload decodes to `hello`. Repeat the same request to see HTTP 200 with the original receipt.

   ```json
   {
     "target": {"kind": "queue", "name": "jobs"},
     "subject": "jobs.requested",
     "contentType": "text/plain",
     "payloadBase64": "aGVsbG8=",
     "deduplicationKey": "hello-job-1"
   }
   ```

2. Send `{"target":{"kind":"queue","name":"jobs"},"limit":1,"waitMs":5000}` to `POST /v1/namespaces/demo/receive`. Read `deliveries[0].deliveryId` and `deliveries[0].lease.token` from the response.
3. Process the payload. Before the lease expires, send `{"leaseToken":"<token from receive>"}` to `POST /v1/namespaces/demo/deliveries/{id}/complete` using the returned delivery ID. HTTP 204 confirms the delivery is completed.

The [standalone setup](auth-profiles.md#standalone-setup) provisions `demo/jobs` and separate publisher and worker keys. If you followed the [local quickstart](quickstart.md#2-open-the-console), substitute `default` for `demo` and use the `starter` key.

## Administration endpoints

In the [federated profile](auth-profiles.md#federated-setup), send a token for the management audience to the management origin. A management binding grants specific list, create and delivery-state actions on queues, topics and subscriptions in its namespace. Retention has separate read and write permissions. Use the private control socket for namespace provisioning, policy and application keys. Paths are relative to `/v1`.

| Method and path | Request or query | Success |
| --- | --- | --- |
| `POST /namespaces/{namespace}/queues` | `{"name":"jobs"}` | 201 with `name`. |
| `GET /namespaces/{namespace}/queues` | Optional `limit` and `after`. | 200 name page. |
| `POST /namespaces/{namespace}/topics` | `{"name":"orders"}` | 201 with `name`. |
| `GET /namespaces/{namespace}/topics` | Optional `limit` and `after`. | 200 name page. |
| `POST /namespaces/{namespace}/topics/{topic}/subscriptions` | `{"name":"audit","filters":["orders.*"]}` | 201 with `name` and `filters`. |
| `GET /namespaces/{namespace}/topics/{topic}/subscriptions` | Path namespace and topic. | 200 with `subscriptions`. |
| `GET /namespaces/{namespace}/queues/{queue}/delivery-state` | Requires `queue:list`. | 200 with delivery state. |
| `PUT /namespaces/{namespace}/queues/{queue}/delivery-state` | `{"paused":true}` or `{"paused":false}`. Requires `queue:pause`. | 200 with delivery state. |
| `GET /namespaces/{namespace}/topics/{topic}/subscriptions/{subscription}/delivery-state` | Requires `subscription:list`. | 200 with delivery state. |
| `PUT /namespaces/{namespace}/topics/{topic}/subscriptions/{subscription}/delivery-state` | `{"paused":true}` or `{"paused":false}`. Requires `subscription:pause`. | 200 with delivery state. |
| `GET /namespaces/{namespace}/messages/{id}/history` | `history:read`, optional `before` delivery ID. | 200 with up to ten deliveries and their attempts. |
| `GET /namespaces/{namespace}/deliveries/{id}/history` | `history:read`. | 200 with a single delivery and its attempts. |
| `GET /namespaces/{namespace}/retention` | Requires `retention:read`. | 200 with the policy and scan status. |
| `PUT /namespaces/{namespace}/retention` | Requires `retention:write`. Supply `{"enabled":true,"retentionDays":30,"expectedRevision":42}`. | 200 with the saved policy and scan status. |

Read the current `revision` before updating. New namespaces start with `enabled=false` and `retentionDays=30`. Revisions are opaque and can skip numbers. Replace `42` with the returned revision. Set `retentionDays` to a whole number of at least seven. Setting `enabled=false` stops automatic cleanup. A stale revision returns HTTP 409, including after deletion and recreation of the namespace. Fetch the latest policy and reconcile changes before retrying. [Scan status and eligibility](operations.md#automatic-cleanup)

Delivery state contains `paused` and `pausedSinceMs` (Unix milliseconds, or null while active). Pause and resume are idempotent and available on the management listener using a token for the configured management audience.

Resource list pages return `items` and `nextAfter`. The page limit defaults to 50 and accepts 1–100. Feed the exact `nextAfter` value into the next request's `after` parameter until it is null.

## Retry policies

On the management listener use either target path.

- `/v1/namespaces/{namespace}/queues/{queue}/retry-policy`
- `/v1/namespaces/{namespace}/topics/{topic}/subscriptions/{subscription}/retry-policy`

Read the policy with `GET` and the namespace permission `retry:read`. For `PUT` or `DELETE` grant `retry:write`. Supply the target's latest revision. For example, if the revision is 12, send this complete JSON body with `PUT`.

```json
{
  "initialDelayMs": 30000,
  "multiplier": 3,
  "maxDelayMs": 900000,
  "maxAttempts": 6,
  "expectedRevision": 12
}
```

All three methods return HTTP 200 on success with the four settings, `source` (`custom` or `default`), `revision`, nullable `updatedAtMs`, `appliesTo` (`new_deliveries`), `retryScheduleMs` and `totalRetryDelayMs`. This example yields waits of `[30000, 90000, 270000, 810000, 900000]` for a total of 35 minutes.

To restore the defaults append `?expectedRevision=13` to the target path and use `DELETE` if 13 is the current revision. On HTTP 409 (`retry_revision_conflict`), fetch the policy again and reconcile changes. See [settings and limits](messaging.md#retry-policies). Each delivery in a history response includes its saved settings in `retryPolicy`.

## Delivery history

Use a management access token with `history:read` for the specified namespace. For example, request `GET /v1/namespaces/demo/messages/123/history` on the management listener. Both endpoints return `namespace`, `messageId`, `targetKind`, `target`, `acceptedAtMs`, `scheduledAtMs`, `deliveries` and `nextBefore`. IDs are decimal strings. Times are Unix milliseconds.

Message pages list the highest delivery IDs first. Pass `nextBefore` as `?before=...` until it is null. Each delivery includes its ID, subscription, stored state, terminal timestamps and reason, optional redrive links, `partial` flag and newest-first `attempts`. A missing or pruned record returns HTTP 404 with `history_not_found`. Missing permissions return HTTP 403.

Each attempt reports `attempt`, `application`, `transport` (http, amqp or webhook), `startedAtMs`, `leaseExpiresAtMs`, `renewals`, `releases`, `lastReleaseMs`, `finishedAtMs`, `outcome`, `failure` and `retryDelayMs`. Outcomes are `leased`, `released`, `completed`, `retry` and `dead_lettered`. Failure causes are `abandoned`, `lease_expired`, `ttl_expired` and `consumer_rejected`. Fields without an applicable or known value are null. [Interpreting attempts](admin.md#delivery-history)

## Errors

Broker-generated API errors have the shape `{"code":"lease_lost","message":"The delivery lease is no longer valid."}`. Branch on the status and code. An intermediate proxy can return a different body format.

| HTTP status | Codes and behavior |
| --- | --- |
| 400 | `invalid_request`, `invalid_lease_token`, `invalid_payload_encoding`. Check the path, JSON and field values. |
| 401 | `unauthorized`. The response carries a Bearer challenge. Invalid OAuth2 access tokens can include `error="invalid_token"` in the challenge. |
| 403 | `forbidden`. Check the logical identity and its permissions. |
| 404 | `namespace_not_found`, `target_not_found`, `topic_not_found`, `api_key_not_found`, `history_not_found`. |
| 408 | `request_body_timeout`. The request body did not arrive within its read budget. |
| 409 | `namespace_already_exists`, `resource_already_exists`, `lease_lost`, `deduplication_conflict`, `retention_revision_conflict`, `no_matching_subscriptions`. |
| 413 | `payload_too_large`. Reduce the HTTP body or decoded message size. |
| 415 | `unsupported_media_type`. Supply a JSON request with the corresponding content type. |
| 429 | `rate_limited`, `request_capacity_exhausted`, `authentication_capacity_exhausted`, `consumer_capacity_exhausted`. Honor `Retry-After` when present. |
| 500 | `internal_error`. Check broker logs and consider whether a submitted write's result is unknown. |
| 503 | `broker_unavailable`, `broker_shutting_down`, `identity_provider_unavailable`, `access_changed`. An `access_changed` response confirms the request was rejected because the access policy changed during that request. A new request is evaluated against the current policy. |

If a connection drops after submitting a mutation, interpret the result conservatively. Replay a deduplicated publish with the original content and key. For receive and settlement, allow lease recovery and make processing idempotent. [SDK outcome model](dotnet-sdk.md#publishing-and-retry)
