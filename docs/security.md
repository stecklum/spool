# Authentication and authorization

SPOOL authenticates a credential, resolves a logical application identity when applicable, and checks the requested namespace and resource against local policy. Provision a separate logical identity whenever two services should have independent permissions, leases or rate budgets.

For `SPOOL_AUTH_CONFIG` deployments, use the [standalone and federated profiles guide](auth-profiles.md) for credential types, the separate management listener, key expiration and local recovery. The legacy configuration in this guide applies when `SPOOL_AUTH_CONFIG` is unset.

## Credential dispatch

[`api::authentication`](../src/broker/api/authentication.rs) accepts one `Authorization: Bearer <credential>` header on protected routes. The token must fit in 16 KiB. It selects a credential path using the token's shape. The router removes the raw header after authentication and passes the typed principal to handlers.

| Credential | Identity and use |
| --- | --- |
| Bootstrap token | A 64-character hexadecimal secret compared in constant time. Use it for administration. It can also access operational routes as a trusted principal. |
| Application API key | A generated key with the `spool_k1` prefix. It resolves to a namespace and application through the broker database. |
| OAuth2 access token | A signed JWT resolved to a local namespace and application through an explicit issuer binding. |

An invalid recognized credential is rejected along its selected path. Invalid credentials and revoked API keys return 401. Authentication can also return 429 when verification capacity is busy, or 503 when required storage or identity-provider keys are unavailable.

## Application API keys

[`broker::security`](../src/broker/security.rs) owns the credential wire type and the principal model. A key combines a random 16-byte identifier with a random 32-byte secret encoded using unpadded Base64url. The store records the key ID, application, namespace, creation and revocation timestamps, and a SHA-256 digest of the random secret. The complete credential is returned on issuance and keys listed later contain metadata only.

To rotate a key, issue a new key for the same application, deploy it, and revoke the old key by ID. Both keys map to the same resource permissions and lease owner. Revocation is persisted. Keep the bootstrap token separate from application secrets and store backups as confidential data.

## Resource authorization

[`security::authorization`](../src/broker/security/authorization.rs) models permissions as exact resource references per `(namespace, application)`. For example, give an API permission to enqueue reports and a worker permission to consume them.

```toml
[[applications]]
namespace = "demo"
application = "report-api"
publish = ["queue:jobs"]

[[applications]]
namespace = "demo"
application = "report-worker"
consume = ["queue:jobs"]
```

Mount the file read-only and set `SPOOL_AUTHORIZATION_CONFIG` to its container path. Publish permissions accept `queue:<name>` and `topic:<name>`. Consume permissions accept `queue:<name>` and `subscription:<topic>/<name>`. Missing permission arrays are empty. The configuration rejects duplicate entries and supports up to 256 identities and up to 64 targets in each permission list. Namespaces in the policy must already exist.

With an application credential, settlement requires the current token, the original application identity, the namespace and current consume permission for the target. An expired or invalid lease returns `lease_lost`, including owner or resource-permission mismatches after the request passes the namespace-level check. Bootstrap administration and the internal webhook worker use trusted access. [Settlement semantics](messaging.md#delivery-lifecycle)

## OAuth2 verification

[`security::oauth2`](../src/broker/security/oauth2.rs) validates RS256 access tokens with `typ` equal to `at+jwt` or `application/at+jwt`. It matches the issuer exactly, checks that the configured audience is present, and verifies the signature and time claims. It requires `iss`, `aud`, `sub`, `client_id`, `jti`, `iat` and `exp`. Optional `nbf` is checked when present. The access token lifetime is at most 3,600 seconds. Keep issuer and broker clocks synchronized.

[`oauth2::config`](../src/broker/security/oauth2/config.rs) accepts one issuer and audience per broker, an explicit HTTPS JWKS URL, and up to 256 unique `(subject, client_id)` bindings. For an Auth0 API, select the RFC 9068 JWT profile and RS256, set the token lifetime to at most one hour, and use the exact issuer, audience and identity claims of a test access token.

```toml
issuer = "https://identity.example.org/"
audience = "https://spool.example.org"
jwks_url = "https://identity.example.org/.well-known/jwks.json"

[[bindings]]
subject = "worker-client@clients"
client_id = "worker-client"
namespace = "demo"
application = "report-worker"
```

Set `SPOOL_OAUTH2_CONFIG` to this file after creating the namespace. The binding selects a logical identity. The separate SPOOL policy grants that identity access to resources. Token scopes and roles do not grant queue or topic permissions. SPOOL verifies JWTs locally without token introspection. To withdraw broker access before an issued token expires, remove the binding or the relevant local permissions and restart the broker.

[`oauth2::jwks`](../src/broker/security/oauth2/jwks.rs) loads public keys at startup and keeps a five-minute snapshot. Fetches are bounded to 128 KiB and 32 entries. The verifier uses eligible 2,048–4,096-bit RSA keys selected by `kid`. It coalesces refreshes, with a ten-second refresh interval limit, a three-second fetch timeout and a five-second lookup budget. Expired snapshots require successful refresh. A valid token with no binding gets 403, and unavailable keys needed for verification result in 503 with `identity_provider_unavailable`.

## Admission limits

[`security::rate_limit`](../src/broker/security/rate_limit.rs) uses monotonic token buckets for protected requests. The global bucket allows 100 requests per second with a burst of 200. Each configured application has 20 requests per second with a burst of 40. Tokens and API keys for the same identity share its bucket. The global counter covers incoming protected requests even if authentication ultimately rejects them.

The HTTP layer also bounds total in-flight requests to 64, expensive authentication attempts to 16, and consumer operations to eight globally. An application can hold at most two receive slots. Long polls occupy slots during the wait. Use a suitably paced client and honor `Retry-After` on 429 responses. [HTTP errors and response codes](http-api.md#errors)
