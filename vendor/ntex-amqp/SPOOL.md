# SPOOL changes to ntex-amqp

This copy is based on ntex-amqp 6.4.0, upstream revision `a10c913788d5dcc2277e2a32242d1c11bd0ceb27`. The two upstream license files apply to this directory.

SPOOL uses manual sender-link draining so SQLite determines whether any messages are ready before the protocol returns unused credit. Outbound delivery handles also retain terminal dispositions across session teardown so a disposition received before a close can be persisted. The application enables manual draining on broker-owned sender links.

Upstream examples and external integration fixtures are omitted from this copy. The SPOOL broker interoperability test covers the changed transport behavior against an independent AMQP client.
