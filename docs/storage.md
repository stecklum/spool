# SQLite storage

## The SQLite store

[`broker::store`](../src/broker/store.rs) is the synchronous persistence boundary. It opens a single writer connection, sets a five-second SQLite busy timeout, requires WAL journal mode, sets `synchronous=FULL`, enables foreign keys and applies migrations. A separate read-only connection can sample [target statistics](operations.md#target-statistics). Run one broker per database.

The schema stores namespaces, queues, topics, subscriptions and filters separately from the message lifecycle. A message carries the original publish data. Delivery rows reference the message and carry target scope, availability, attempt count, lease, owner and terminal timestamps. The deduplication index records the original message ID for each namespace, target and key. API keys have their own namespace-scoped table.

Persisted rows are reconstructed through validated domain types. The store checks IDs, timestamps, MIME values, header structure and TTL consistency when reading a message. Conversion and integrity errors become store errors rather than inconsistent deliveries.

## Storage module index

| Source module | Responsibilities |
| --- | --- |
| [`store::actor`](../src/broker/store/actor.rs) | [Bounded command dispatch, long polling and tracing](#the-storage-actor) |
| [`store::publish`](../src/broker/store/publish.rs) | [Message insertion, fan-out and deduplication](#publish-transaction) |
| [`store::consume`](../src/broker/store/consume.rs) | [Reservation, renew, abandon and batch settlement](#receive-and-settlement-transactions) |
| [`store::recovery`](../src/broker/store/recovery.rs) | [Lazy expiration, lease recovery and retry transitions](#recovery) |
| [`store::delivery_pause`](../src/broker/store/delivery_pause.rs) | [Transactional delivery state and per-target clock](#upgrading-from-schema-19) |
| [`store::dead_letters`](../src/broker/store/dead_letters.rs) | [Target-scoped terminal delivery reads](#dead-letter-queries) |
| [`store::namespaces`](../src/broker/store/namespaces.rs) | [Namespace creation, existence and pagination](#resource-and-key-storage) |
| [`store::resources`](../src/broker/store/resources.rs) | [Queues, topics, subscriptions and filters](#resource-and-key-storage) |
| [`store::api_keys`](../src/broker/store/api_keys.rs) | [Key issuance, verification, listing and revocation](#resource-and-key-storage) |
| [`store::migrations`](../src/broker/store/migrations.rs) | [Transactional schema upgrades](#schema-migrations) |
| [`store::retention`](../src/broker/store/retention.rs) | [Bounded pruning of complete message histories](operations.md#retention) |
| [`store::projection`](../src/broker/store/projection.rs) | Shared delivery status and counts for inspection and monitoring |
| [`store::statistics`](../src/broker/store/statistics.rs) | [Read-only consistent target aggregation](operations.md#target-statistics) |
| [`actor::group_commit`](../src/broker/store/actor/group_commit.rs) | [Experimental transaction grouping in tests](#durability-and-crash-recovery) |

[Embedded SQL statements](../src/broker/store/scripts) stay next to the storage modules. They define selection, mutation and pagination behavior and are compiled into the broker.

## The storage actor

The actor bridges async request handlers and the SQLite thread. A 32-entry Tokio channel applies backpressure. A caller reserves capacity, sends the typed command, and awaits its oneshot reply. Once queued, an operation can still commit if the caller drops the reply receiver.

The envelope carries enqueue time, the parent tracing span and its dispatcher. This lets the worker create a child storage span across the thread boundary. Queue wait starts at enqueue, while command duration measures synchronous handling. The channel gauge measures used capacity, including reserved permits.

A long poll checks for available data through short commands. On an empty result it waits outside the SQLite worker for a publish notification, the next persisted retry or recovery deadline, channel closure or its long-poll deadline. A notification subscription is acquired before checking storage to avoid missing a publication that commits just before the wait. An already submitted receive can complete its transaction beyond the requested wait deadline.

## Publish transaction

`store::publish` opens an immediate transaction. It validates the namespace and first looks up a scoped deduplication key if provided. A matching replay reconstructs the original receipt. A content mismatch aborts with a conflict.

For a new publication the store resolves the queue or matching subscriptions, inserts the original message, copies its expiration into every initial delivery, and inserts the deduplication record when supplied. These writes commit together. The actor signals waiting consumers after committing a newly created message. A replay returns the original receipt without creating another delivery.

## Receive and settlement transactions

A receive validates the target and permissions, obtains an immediate transaction, and samples the broker's wall clock after taking the SQLite writer lock. It runs target-scoped recovery, selects eligible rows in availability-time and ID order, and reserves them with new lease tokens. Each successful reservation increments the attempt counter. Reconstructed messages and leases are returned after commit.

Settlement checks ownership and resource authorization for application principals before the token-based transition. Renew retains the token and is bounded by the message TTL. Complete clears the token and owner. Abandon delegates to the same failure transition policy as lease recovery. Explicit rejection clears the lease and records `consumer_rejected` on the delivery and current attempt in one transaction.

Complete batch validates distinct delivery IDs in one namespace before opening an immediate transaction. Every entry is evaluated at the same transaction timestamp. Individual invalid leases produce `lease_lost`. A technical error aborts the transaction and rolls back earlier writes. The store supports up to 100 entries internally. HTTP limits the batch to 16.

## Recovery

`store::recovery` processes TTL expiry first, expired leases next, and any remaining exhausted available rows last. The order gives `ttl_expired` precedence when both TTL and retry limits apply. A failed delivery has its lease and owner removed. Retry scheduling uses the failure timestamp and the backoff from [the delivery model](messaging.md#delivery-lifecycle).

The active TTL index covers only available and leased deliveries with an expiry. Each delivery keeps the same expiry as its message through checks and a synchronization trigger. Partial indexes also narrow exhausted-attempt and expired-lease scans. Recovery tallies are emitted as metrics only after their transaction commits.

## Dead-letter queries

`store::dead_letters` checks the requested queue or subscription and uses one deferred read transaction to list persisted dead letters and reconstruct their messages. Results are ordered by dead-letter timestamp descending, then delivery ID descending. An expired item appears in this view after the receive path has performed its transition. The query leaves the delivery states unchanged.

## Resource and key storage

- `store::namespaces` owns registration, lookup and name pagination. It requests one row beyond the page limit to determine if a continuation cursor is needed.
- `store::resources` stores queues and topics in their namespaces and persists subscription filters transactionally alongside their subscription. Target checks validate the exact queue or topic/subscription pair. Publish loads filters for the target topic to decide fan-out.
- `store::api_keys` records issued key IDs, digests and logical identities after validating the namespace. Authentication checks expiration and revocation and compares digests in constant time. Listing retains active, expired and revoked metadata. Revocation preserves the original timestamp after the first successful revoke.

## Schema migrations

The broker supports schema version **25**. All pending scripts, including the `PRAGMA user_version` update, run in one immediate transaction at startup. A version newer than the binary supports causes startup to fail.

| Migration | Schema change |
| --- | --- |
| 001 | Messages |
| 002 | Queues, topics, subscriptions and filters |
| 003 | Deliveries and deduplication |
| 004 | Lease and receive fields and indexes |
| 005 | Expired-lease indexes |
| 006 | TTL, retry and dead-letter data |
| 007 | Namespace registration and integrity checks |
| 008 | API-key storage and listing index |
| 009 | Lease owner |
| 010 | Backfilled delivery TTL, consistency triggers and partial recovery indexes |
| 011 | Namespace/message and deduplication/message indexes for bounded retention scans |
| 012 | Console roles, configuration revisions, audit, redrive markers and inspection indexes |
| 013 | Removal timestamps for redriven dead letters |
| 014 | API key expiration timestamps, with existing keys retained for migration |
| 015 | Active authentication policy and revisions |
| 016 | Correlated AMQP publish receipts and expiry index |
| 017 | First-run installation and local administration |
| 018 | Scheduled delivery timestamps and consistency triggers |
| 019 | Index for cross-namespace dead-letter ordering by failure time |
| 020 | Per-target pause timeline and delivery clock offsets |
| 021 | Per-namespace automatic retention policies, scan checkpoints and due-time index |
| 022 | Per-delivery attempts, upgrade boundary and reverse redrive lookup |
| 023 | Queue and subscription retry policies, delivery snapshots and up to ten attempts |
| 024 | Explicit consumer rejection on deliveries and their attempt histories |
| 025 | Ordering keys and indexed head promotion per queue or subscription |

SDK publishes over AMQP write their short-lived receipt in the same SQLite transaction as the publish. Receipts retain the original result, delivery count and publishing identity without storing payloads or credentials. Subsequent AMQP publishes through the SDK remove expired rows in bounded batches.

Keep verified backups for upgrades. Restore from a compatible backup when reverting to a binary that cannot open the upgraded schema. [Upgrade procedure](operations.md#upgrade)

### Upgrading from schema 24

Migration 025 adds nullable ordering keys and three partial indexes for pending work by key, available heads and heads whose TTL expires before or at the next retry. Existing deliveries remain independent, including leased and scheduled work. Allow time and space for the index build and keep a verified pre-upgrade backup for rollback.

The publish transaction checks pending deliveries by namespace, target kind, queue or topic name, subscription name and ordering key. A topic publish performs the check separately for each matching subscription. The transaction marks followers as blocked before commit. Receive filters on this flag before the batch limit.

A SQLite trigger promotes the oldest still-pending delivery by ID for that target and key when the head becomes terminal, including in batch settlement and TTL recovery. A follower expiring out of turn never promotes other work. Promotion sets the earliest availability to the later of the original schedule and the promotion time on the target's active clock. The original TTL deadline stays in place.

An empty receive looks up the next lease expiry, availability and relevant retry expiry separately. Blocked followers do not set a wake-up deadline. After a successful completion or explicit dead-letter commit, the broker wakes consumers of each queue or subscription where a new head was promoted. A batch wakes each affected target once.

### Upgrading from schema 23

Migration 024 updates the allowed dead-letter reasons and rebuilds the attempts table. Allow temporary space and startup time for the delivery and history data. Existing leases, dead letters, redrive links and delivery IDs are preserved. Take a verified backup before the upgrade to allow a rollback to schema 23.

### Upgrading from schema 22

Migration 023 seeds the default policy for existing queues and subscriptions. Existing deliveries keep their original five-attempt limit. The migration rebuilds the attempts table and the exhausted-deliveries index in the startup transaction. Allow temporary disk space and startup time for that work. A rollback to a broker supporting only schema 22 requires a pre-upgrade backup.

### Upgrading from schema 21

Back up the volume before upgrading. Migration 022 records the highest existing delivery ID and seeds only leases still in progress. Their original start time and transport remain unknown. An existing lease retains its actual attempt number even if it predates the five-attempt limit. The broker marks all pre-upgrade deliveries as partial, including those with no known attempts. New reservations are recorded immediately. Allow time for the lease scan and indexing of existing redrive links. Use the pre-upgrade backup if reverting to an older broker.

The broker commits history in the same transaction as each delivery change. Each delivery keeps up to ten rows until deletion. Both manual and automatic retention cascade to the attempt rows. Allow additional storage for long-lived histories, especially deduplicated messages and dead letters. See [delivery history](admin.md#delivery-history).

### Upgrading from schema 20

Back up the volume before starting the new broker. Migration 021 creates a disabled policy for each existing namespace and rebuilds two message-ID indexes to cover the full delivery and deduplication foreign keys. This keeps deletion checks scoped to one message. Allow extra startup time and free space for the index rebuild on large volumes. Existing namespaces keep all history and automatic cleanup stays off until explicitly enabled. Deleting a namespace drops its policy. Each new namespace and policy change receives a fresh revision from a database-wide sequence, so reusing a name invalidates earlier edits. The [retention worker](operations.md#automatic-cleanup) stores each scan checkpoint in the same transaction as the deletions. A downgrade requires a compatible pre-upgrade backup.

### Upgrading from schema 19

Take a consistent [backup](operations.md#backup-and-restore), then start the new broker on the same volume with the same authentication configuration. Migration 020 starts existing queues and subscriptions active with zero accumulated pause time. Existing deadlines, leases, receipts and audit rows keep their values. If you need to return to a binary that supports only schema 19, restore the pre-upgrade backup into a separate volume. That backup represents the state at the time it was created.

The broker records each pause or resume and its audit event in one immediate transaction. It indexes periods by target and start time, so that a late lease recovery can determine how much active time had passed when the lease expired. The indexed delivery columns `available_at_unix_ms` and `message_expires_at_unix_ms` store target-clock deadlines after this migration. Each delivery keeps the offset from its publish time. Lease deadlines, audit times and original message timestamps use wall time. A state change updates the timeline without scanning or rewriting the backlog.

## Durability and crash recovery

A crash before transaction commit leaves no partial message or fan-out. A crash after commit can leave a valid publication, reservation or settlement even if the client lost the response. SQLite recovers the committed WAL on restart. Preserve the whole SQLite directory until the database has been cleanly stopped or copied with the online backup API.

`actor::group_commit` is compiled for tests. It groups adjacent publishes without crossing other commands, limits groups to 16 items and 1 MiB of payload, and uses savepoints for isolated business rejections. Receipts and availability notifications occur only after the outer commit. The production actor commits each publish independently.

The process tests exercise crash boundaries for publish, fan-out, receive, batch settlement and migrations. The recovery guarantees concern process failure and depend on the storage system honoring SQLite's durability requirements. [Testing and fault injection](testing.md#process-crash-and-restore-tests)
