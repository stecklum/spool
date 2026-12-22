# Authentication profiles

The [Docker quickstart](quickstart.md) uses local password administration and a starter queue on a fresh volume. Keep that setup on a trusted host. The profiles below apply when you supply an authentication file. An existing explicitly configured database requires its authentication configuration at startup.

Set `SPOOL_AUTH_CONFIG=/etc/spool/auth.toml` to use separate application and administration access with a private Unix control socket. Use the same application policy in either profile.

| Access | Standalone | Federated |
| --- | --- | --- |
| Data listener | Expiring application API keys | RFC 9068 JWT access tokens for the data audience. Expiring API keys can be enabled explicitly. |
| Management listener | Disabled | An OIDC console and a scoped REST provisioning API. The REST API uses a separate JWT audience. |
| Control socket | Local provisioning, policy and key management | Same operations, including recovery when the identity provider is unavailable |

The broker selects the permitted credentials and routes independently on each listener. Both profiles use namespace- and target-scoped workload permissions. A credential rotation that preserves the application identity also preserves lease ownership.

## Standalone setup

Save this deployment configuration as `auth.toml`. The control UID identifies the host operator in the broker's user namespace. The example uses UID and GID `20001` for the operator and the image's UID `10001` for the broker.

```toml
version = 1

[data.api_keys]
enabled = true
max_ttl = "2160h"

[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
```

With a matching image built from source (`docker build -t spool:local .`), this rootful Linux example keeps the application port on host loopback. Keep the mounted TOML file readable by UID `10001`.

```sh
sudo install -d -o 10001 -g 20001 -m 2750 /run/spool-control
sudo install -d -o 20001 -g 20001 -m 0700 /run/spool-secrets

docker run -d --name spool-auth-demo --stop-timeout 60 \
  --publish 127.0.0.1:3000:3000 \
  --mount type=volume,source=spool-auth-demo,target=/var/lib/spool \
  --mount "type=bind,source=$PWD/auth.toml,target=/etc/spool/auth.toml,readonly" \
  --mount type=bind,source=/run/spool-control,target=/run/spool-control \
  --env SPOOL_BIND_ADDR=0.0.0.0:3000 \
  --env SPOOL_ALLOW_REMOTE_BIND=1 \
  --env SPOOL_AUTH_CONFIG=/etc/spool/auth.toml \
  --env SPOOL_TELEMETRY=off \
  spool:local
```

Keep the socket in a dedicated directory. Spool creates it with mode `0660`, and the setgid parent directory assigns the operator group. The broker checks the kernel-provided peer UID against `allowed_uids`. Mount the volume and the control directory only where needed. Keep the socket out of the proxy and application containers. With user namespace remapping, use the ownership and peer UID that the broker sees. Spool holds an exclusive lock beside the socket and reclaims a broker-owned socket left by an abrupt stop after confirming it has no listener. Keep the lock file in place. A normal shutdown removes the socket.

Save the local permissions as `policy.toml`. `report-api` can publish jobs. `report-worker` can receive jobs and settle its leases.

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

On an empty volume, the socket accepts local provisioning before the broker reports ready. Build the matching host CLI with `cargo build --locked --bin spoolctl` and put `target/debug/spoolctl` on the operator's PATH. Run these commands as the configured operator.

```sh
spoolctl --socket /run/spool-control/admin.sock namespace create demo
spoolctl --socket /run/spool-control/admin.sock queue create --namespace demo jobs
spoolctl --socket /run/spool-control/admin.sock policy apply --file ./policy.toml
spoolctl --socket /run/spool-control/admin.sock policy status

spoolctl --socket /run/spool-control/admin.sock api-key issue \
  --namespace demo --application report-api --ttl 2160h \
  --secret-out /run/spool-secrets/report-api.key

spoolctl --socket /run/spool-control/admin.sock api-key issue \
  --namespace demo --application report-worker --ttl 2160h \
  --secret-out /run/spool-secrets/report-worker.key
```

The CLI creates each output file with mode `0600` and prints the new key ID. Transfer the key to its client's secret store and remove the staging file after the transfer. Use each key in `Authorization: Bearer <credential>` for the [HTTP queue lifecycle](http-api.md#example-queue-lifecycle).

For topics and subscriptions, create the targets before applying a policy that grants access to them.

```sh
spoolctl --socket /run/spool-control/admin.sock topic create --namespace demo orders
spoolctl --socket /run/spool-control/admin.sock subscription create \
  --namespace demo --topic orders audit --filter 'orders.*'
```

To rotate a key, issue an overlapping credential for the same application to a new file, deploy it, verify the client can operate, and revoke the old key by ID.

```sh
spoolctl --socket /run/spool-control/admin.sock api-key list --namespace demo
spoolctl --socket /run/spool-control/admin.sock api-key revoke \
  --namespace demo --id "$OLD_KEY_ID"
```

The list command returns key metadata and a `next_after` cursor. Supply `--after ID` for the next page.

## Federated setup

Use a separate HTTPS origin for management, restricted to operator and automation networks. The identity provider needs a distinct client for the console, each workload, and each management automation. Register an OIDC confidential web client with RS256 ID tokens, `client_secret_post`, Code Flow and PKCE. The example callback is `https://spool-ops.example.net/admin/api/v1/session/callback`. Configure phishing-resistant MFA for privileged operators and verify the provider's `acr` value. Keep the console client secret in a read-only file.

Replace `auth.toml` with the following. Configure the broker data listener for the chosen port. The example proxy sends `spool.example.net` to port 3000 and `spool-ops.example.net` to port 3001. Keep both upstream ports private and retain the original path, `Authorization` and `Origin` headers. Disable proxy buffering for live-console SSE and automatic proxy retry for writes. [Proxy and TLS requirements](configuration.md#network-and-tls)

```toml
version = 1

[data.api_keys]
enabled = false
max_ttl = "2160h"

[data.oauth2]
issuer = "https://id.example.net/"
jwks_url = "https://id.example.net/.well-known/jwks.json"
audience = "https://spool.example.net"
max_token_ttl = "15m"

[management]
bind_addr = "0.0.0.0:3001"
origin = "https://spool-ops.example.net"

[management.oidc]
issuer = "https://id.example.net/"
client_id = "spool-console"
client_secret_file = "/run/secrets/spool-console-oidc"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "urn:example:acr:webauthn"

[management.oauth2]
issuer = "https://id.example.net/"
jwks_url = "https://id.example.net/.well-known/jwks.json"
audience = "https://spool-ops.example.net"
max_token_ttl = "5m"

[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
```

Configure the IdP to issue RS256 access tokens of type `at+jwt` or `application/at+jwt` with the intended single audience and the configured maximum lifetime. Use `private_key_jwt` at the IdP to authenticate each service client with a signed assertion and keep its private key at the signing service. The token exchange belongs to the client and IdP. Spool verifies the resulting access token. Use the exact issuer, including its trailing slash if present. Inspect verified sample tokens to obtain the exact subject and client ID. [SDK setup for a signed client assertion](dotnet-sdk.md#administration-client)

Append these bindings and console grants to the sample `policy.toml`. They bind the two workloads to their existing application identities and give the provisioning automation queue list and create access in `demo`.

```toml
[[data_oauth_bindings]]
issuer = "https://id.example.net/"
subject = "report-api-client@clients"
client_id = "report-api-client"
namespace = "demo"
application = "report-api"

[[data_oauth_bindings]]
issuer = "https://id.example.net/"
subject = "report-worker-client@clients"
client_id = "report-worker-client"
namespace = "demo"
application = "report-worker"

[[management_oauth_bindings]]
issuer = "https://id.example.net/"
subject = "spool-provisioner@clients"
client_id = "spool-provisioner"
namespace = "demo"
permissions = ["queue:list", "queue:create"]

[[console_grants]]
issuer = "https://id.example.net/"
subject = "oidc|platform-admin"
role = "admin"
scope = "broker"

[[console_grants]]
issuer = "https://id.example.net/"
subject = "oidc|report-operator"
role = "operator"
scope = "namespace"
namespace = "demo"
```

Apply the policy on the control socket. Sign in at `https://spool-ops.example.net/admin/` and verify a publish, receive and settlement on the data origin before giving clients access. A provisioner can use its management token to send `POST /v1/namespaces/demo/queues` to the management origin. The management API authorizes queue, topic and subscription list and create separately. Grant `queue:pause` or `subscription:pause` to an automation that manages delivery for those targets in its namespace. Use the corresponding list permission to read delivery state. Use `retry:read` for inspecting [retry policies](http-api.md#retry-policies) and `retry:write` for replacing or resetting them in that namespace. Grant `history:read` to inspect [delivery attempts](http-api.md#delivery-history) in a namespace. Grant `retention:read` for inspection and `retention:write` to change [automatic retention](operations.md#automatic-cleanup). Write access allows permanent deletion of eligible history across the namespace. Namespace setup, policy and key lifecycle management are available through the local control path or applicable console views.

A namespace-scoped console role sees the resources and delivery information in its assigned namespaces. Broker-wide telemetry and diagnostics require a broker-scoped role. Use the socket to change console grants. Publishing a new policy revision ends existing console sessions and live streams, so operators sign in again under the new grants.

The data origin rejects a management token. The management origin rejects a data token. The queue provisioner receives 403 on a topic list request because its grant covers only queues. Use the local control socket to provision namespaces and issue application keys. Console requests use cookies on `/admin/`. Sign in normally to view the console. If the broker cannot refresh the public keys needed to authenticate a token, the affected JWT request returns 503. Readiness tracks the applied policy and database health. The local socket remains available to apply a policy that removes a binding.

## Console confirmation

By default (`SPOOL_ADMIN_PRIVILEGED_AUTH=step-up`), issuing or revoking a key and applying or restoring configuration require fresh authentication. In the federated profile, this is checked using evidence in the signed ID token. SPOOL uses the original sign-in if it already meets the configured authentication class and includes an `auth_time` within `privileged_max_auth_age` (at most five minutes). Otherwise, the action pauses. Follow the link in its dialog and sign in with the same account. SPOOL requests `prompt=login`, `max_age=0` and the configured `acr_values`. Submit the change again in the original tab once the prompt disappears.

For Auth0 tenants requiring general MFA, set this value in the existing `[management.oidc]` section and configure an [Auth0 post-login Action](https://auth0.com/docs/secure/multi-factor-authentication/step-up-authentication/configure-step-up-authentication-for-web-apps) to challenge the console client for that value. Disable remembered-browser bypass for the challenge.

```toml
privileged_acr = "http://schemas.openid.net/pape/policies/2007/06/multi-factor"
```

Only this value allows an `amr` array containing `mfa` as an alternative to an exact `acr` match. Keep a specific class such as WebAuthn if your policy requires it. The provider must then return that exact `acr`. If confirmation fails after a successful provider login, check the broker warning for claim presence and verify the provider policy and authentication time. Never share tokens or authorization codes.

### Use the existing Admin session

Set `SPOOL_ADMIN_PRIVILEGED_AUTH=session` in the broker's startup environment (for Docker Compose, under the broker service's `environment`), then restart the broker or recreate its container to apply the environment. Sign in normally once after restart. Key issuance, key revocation, configuration apply and configuration restore no longer prompt for another password or IdP login while the session is valid. The console's ordinary action confirmations still apply.

This works for local and federated consoles. Exact Admin grants, request origin and CSRF checks, session expiration, policy changes, logout and audit records still apply. The private recovery listener and machine management API are unchanged. Keep MFA required for initial sign-in if you rely on it: session mode accepts the login assurance from your provider without asking for a stronger or more recent authentication at action time. An authenticated Admin session therefore carries these privileges for its lifetime. Keep `step-up` if each sensitive action needs stronger or more recent authentication. Unset the variable or set it to `step-up` and restart to restore the default. Unknown values fail startup for an enabled console.

## Local policy changes and recovery

Use the policy revision to safeguard an edit against a concurrent update. Read the active revision before preparing the change, then supply it when applying the edited manifest.

```sh
revision=$(spoolctl --socket /run/spool-control/admin.sock policy status)
spoolctl --socket /run/spool-control/admin.sock policy apply \
  --file ./policy.toml --expected-revision "$revision"
```

To respond to a compromised access-token signing key, add its issuer and key ID to the local policy and apply the revision. The block applies to any data or management access-token profile with that issuer. Rotate the key at the provider before removing the entry.

```toml
[[blocked_jwks_keys]]
issuer = "https://id.example.net/"
key_id = "compromised-token-kid"
```

Prepare an issuer change by removing its policy bindings, console grants and blocked key entries through the current control socket. Change the deployment configuration, restart, and apply the entries for the replacement issuer. Verify access before reopening the affected routes.

## Backup and restore

Restore into an isolated location and reconcile the active policy, role changes and key revocations against the state before failure. Reopen traffic after authenticated operations succeed. [Backup and restore](operations.md#backup-and-restore)

Webhook and monitoring settings can still use their operational configuration. Configure `SPOOL_ADMIN_OUTBOUND_ORIGINS` for approved webhook origins with these profiles. [Webhook settings](webhooks.md) · [Monitoring settings](operations.md)
