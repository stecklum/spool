# SDK conventions

- Give each language one package and one documented entry point for messaging. Follow that language's usual installation, configuration and lifecycle conventions.
- Keep publishing, receipts, delivery handlers and credential roles independent of the transport. Applications select the transport and its endpoints in configuration.
- Validate configuration and check required broker capabilities before exchanging messages. Explain missing capabilities or unsupported limits in terms the operator can act on.
- Return only outcomes the broker confirmed. Preserve uncertainty when a connection or response is lost, and keep retries within the operation's safe idempotency contract.
- Verify transport interchange with the same application code against real broker listeners and test the packaged SDK.
