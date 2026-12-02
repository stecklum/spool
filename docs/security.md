# Authentication and authorization

SPOOL authenticates a credential, resolves a logical application identity when applicable, and checks the requested namespace and resource against local policy. Provision a separate logical identity whenever two services should have independent permissions, leases or rate budgets.

Use the [authentication profiles guide](auth-profiles.md) to configure standalone application keys or federated OAuth2 and OIDC. Both profiles expose a private Unix control socket for local administration.

## Credential dispatch

[`api::target`](../src/broker/api/target.rs) accepts one `Authorization: Bearer <credential>` header on protected routes. The token must fit in 16 KiB. It selects a credential path using the token's shape. The router removes the raw header after authentication and passes the typed principal to handlers.

| Credential | Identity and use |
| --- | --- |
| Application API key | A generated key with the `spool_k1` prefix. It resolves to a namespace and application through the broker database. |
| OAuth2 access token | A signed JWT resolved to an application identity for data access or namespace permissions for management. |

An invalid recognized credential is rejected along its selected path. Invalid credentials and revoked API keys return 401. Authentication can also return 429 when verification capacity is busy, or 503 when required storage or identity-provider keys are unavailable.

## Application API keys

[`broker::security`](../src/broker/security.rs) owns the credential wire type and the principal model. A key combines a random 16-byte identifier with a random 32-byte secret encoded using unpadded Base64url. The store records the key ID, application, namespace, creation, expiry and revocation timestamps, and a SHA-256 digest of the random secret. The complete credential is returned on issuance and keys listed later contain metadata only.

To rotate a key, issue a new key for the same application, deploy it, and revoke the old key by ID. Both keys map to the same resource permissions and lease owner. Revocation is persisted. Keep application secrets and database backups confidential.

## Resource authorization

[`security::authorization`](../src/broker/security/authorization.rs) models permissions as exact resource references per `(namespace, application)`. For example, give an API permission to enqueue reports and a worker permission to consume them.

```toml
version = 1

[[applications]]
namespace = "demo"
application = "report-api"
publish = ["queue:jobs"]

[[applications]]
namespace = "demo"
application = "report-worker"
consume = ["queue:jobs"]
```

Apply this policy over the control socket with `spoolctl policy apply --file policy.toml`. Publish permissions accept `queue:<name>` and `topic:<name>`. Consume permissions accept `queue:<name>` and `subscription:<topic>/<name>`. Missing permission arrays are empty. The configuration rejects duplicate entries and supports up to 256 identities and up to 64 targets in each permission list. Namespaces and resources referenced by the policy must already exist.

With an application credential, settlement requires the current token, the original application identity, the namespace and current consume permission for the target. An expired or invalid lease returns `lease_lost`, including owner or resource-permission mismatches after the request passes the namespace-level check. [Settlement semantics](messaging.md#delivery-lifecycle)

## OAuth2 verification

[`security::oauth2`](../src/broker/security/oauth2.rs) validates RS256 access tokens with `typ` equal to `at+jwt` or `application/at+jwt`. It matches the issuer and the single audience configured for the listener, verifies the signature and checks time claims. It requires `iss`, `aud`, `sub`, `client_id`, `jti`, `iat` and `exp`. Optional `nbf` is checked when present. Configure lifetimes up to 15 minutes for data and five minutes for management. Keep issuer and broker clocks synchronized.

The [federated configuration](auth-profiles.md#federated-setup) defines each issuer, audience and HTTPS JWKS URL. The policy manifest binds `(issuer, subject, client_id)` to application identities or provisioning permissions. Apply a policy revision over the control socket to withdraw a grant or block a signing key. SPOOL verifies JWTs locally and uses its policy to determine resource access.

[`oauth2::jwks`](../src/broker/security/oauth2/jwks.rs) keeps a five-minute snapshot of public keys. Fetches are bounded to 128 KiB and 32 entries. The verifier uses eligible 2,048–4,096-bit RSA keys selected by `kid`. It coalesces refreshes, with a ten-second refresh interval limit, a three-second fetch timeout and a five-second lookup budget. Expired snapshots require successful refresh. A valid token with no binding gets 403, and unavailable keys needed for verification result in 503 with `identity_provider_unavailable`.

## Admission limits

[`security::rate_limit`](../src/broker/security/rate_limit.rs) uses monotonic token buckets for protected requests. The global bucket allows 100 requests per second with a burst of 200. Each configured application has 20 requests per second with a burst of 40. Tokens and API keys for the same identity share its bucket. The global counter covers incoming protected requests even if authentication ultimately rejects them.

The HTTP layer also bounds total in-flight requests to 64, expensive authentication attempts to 16, and consumer operations to eight globally. An application can hold at most two receive slots. Long polls occupy slots during the wait. Use a suitably paced client and honor `Retry-After` on 429 responses. [HTTP errors and response codes](http-api.md#errors)
