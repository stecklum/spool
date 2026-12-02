# Authentication profiles

Set `SPOOL_AUTH_CONFIG=/etc/spool/auth.toml` to use separate application and administration access with a private Unix control socket. Use the same application policy in either profile.

| Access | Standalone | Federated |
| --- | --- | --- |
| Data listener | Expiring application API keys | RFC 9068 JWT access tokens for the data audience. API keys can be enabled explicitly during migration. |
| Management listener | Disabled | An OIDC console and a scoped REST provisioning API. The REST API uses a separate JWT audience. |
| Control socket | Local provisioning, policy and key management | Same operations, including recovery when the identity provider is unavailable |

The broker selects the permitted credentials and routes independently on each listener. Both profiles use namespace- and target-scoped workload permissions. A credential rotation that preserves the application identity also preserves lease ownership. Existing deployments select the [legacy authentication settings](security.md) by leaving `SPOOL_AUTH_CONFIG` unset.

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

Keep the socket in a dedicated directory. Spool creates it with mode `0660`, and the setgid parent directory assigns the operator group. The broker checks the kernel-provided peer UID against `allowed_uids`. Mount the volume and the control directory only where needed. Keep the socket out of the proxy and application containers. With user namespace remapping, use the ownership and peer UID that the broker sees. If a socket path remains after an abrupt stop, confirm the previous broker has stopped before removing the stale socket. A normal shutdown removes its own socket.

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

On an empty volume, the socket accepts local provisioning before the broker reports ready. Build the matching host CLI with `cargo build --locked --bin spoolctl` and put `target/debug/spoolctl` on the operator's PATH. Run these commands as the configured operator. On an existing volume, reuse its already provisioned resources.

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

Replace `auth.toml` with the following. Preserve the existing broker data listener settings. The example proxy sends `spool.example.net` to port 3000 and `spool-ops.example.net` to port 3001. Keep both upstream ports private and retain the original path, `Authorization` and `Origin` headers. Disable proxy buffering for live-console SSE and automatic proxy retry for writes. [Proxy and TLS requirements](configuration.md#network-and-tls)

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

Apply the policy on the control socket. Sign in at `https://spool-ops.example.net/admin/` and verify a publish, receive and settlement on the data origin before giving clients access. A provisioner can use its management token to send `POST /v1/namespaces/demo/queues` to the management origin. The management API authorizes queue, topic and subscription list and create separately. Namespace setup, policy and key lifecycle management are available through the local control path or applicable console views.

A namespace-scoped console role sees the resources and delivery information in its assigned namespaces. Broker-wide telemetry and diagnostics require a broker-scoped role. Use the socket to change console grants. Publishing a new policy revision ends existing console sessions and live streams, so operators sign in again under the new grants.

The data origin rejects a management token. The management origin rejects a data token. The queue provisioner receives 403 on a topic list request because its grant covers only queues. Routes outside the listener's surface return 404, including the legacy key issuance route on the management listener. Console requests use cookies on `/admin/` and require fresh MFA evidence for sensitive changes. If the broker cannot refresh the public keys needed to authenticate a token, the affected JWT request returns 503. Readiness tracks the applied policy and database health. The local socket remains available to apply a policy that removes a binding.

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

## Migration and restore

1. Back up the database, record current application identities and review the active grants. Preserve each `(namespace, application)` pair for workers with existing leases. Drain leases acquired through the legacy bootstrap credential before cutover. The `spool-internal-webhook-` prefix is reserved for internal lease ownership. Rename any application with that prefix after draining its existing leases.
2. Start the new profile with the existing volume and an explicitly applied policy. Transfer workload bindings and console grants into the manifest. The active policy is stored in SQLite and is used on restart. The deployment TOML continues to own listener and identity-provider settings.
3. For an API-key cutover, enable `data.api_keys` and set `legacy_keys_until_unix_secs` to the future Unix timestamp of the migration deadline. Rotate keys issued without expiry or move clients to OAuth2 before the deadline. Remove the deadline afterward. In a fully federated deployment, disable data API keys once all clients have moved.
4. Verify HTTPS routing, the console and provisioning API when configured, credential rejection across audiences, and recovery through the socket during a JWKS outage. The selected authentication profile controls HTTP access. Remove the legacy bootstrap secret from the new deployment.
5. Restore into an isolated location and reconcile the active policy, role changes and key revocations against the state before failure. Reopen traffic after authenticated operations succeed. [Backup and restore](operations.md#backup-and-restore)

Webhook and monitoring settings can still use their operational configuration. Configure `SPOOL_ADMIN_OUTBOUND_ORIGINS` for approved webhook origins with these profiles. [Webhook settings](webhooks.md) · [Monitoring settings](operations.md)
