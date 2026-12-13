use crate::broker::store::LATEST_SCHEMA_VERSION;
use std::{
    env,
    path::Path,
    time::{Duration, UNIX_EPOCH},
};

use rusqlite::{Connection, Row};

use crate::broker::{
    crash_support::{CrashPoint, CrashProcess, REPETITIONS, assert_database_integrity},
    message::MessageTtl,
    publish::PublishOutcome,
    security::{ApiKey, ApiKeyIdentity, Principal, authorization::AuthorizationPolicy},
};

use super::super::crash_tests::{jobs, namespace, publication, with_queue};
use super::*;

const RESERVED_AT: i64 = 300_000;
const SETTLED_AT: i64 = RESERVED_AT + 100;
const TTL_EXPIRY: i64 = RESERVED_AT + 15_000;

fn at(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.try_into().unwrap())
}

fn target() -> DeliveryTarget {
    DeliveryTarget::Queue("jobs".parse().unwrap())
}

fn access(owner: &str) -> ConsumerAccess {
    let policy = AuthorizationPolicy::parse(
        format!(
            r#"
        [[applications]]
        namespace = "demo"
        application = "{owner}"
        consume = ["queue:jobs"]
    "#
        )
        .as_bytes(),
    )
    .unwrap();
    let principal = Principal::ApiKey(ApiKeyIdentity {
        namespace: namespace(),
        application: owner.parse().unwrap(),
        key_id: ApiKey::generate().unwrap().id(),
        expires_at: None,
    });
    policy.consumer_access(&principal, &namespace()).unwrap()
}

fn receive(
    store: &mut SqliteMessageStore,
    access: &ConsumerAccess,
    now: i64,
    limit: usize,
) -> Vec<LeasedDelivery> {
    store
        .receive_batch_with_clock(access, &namespace(), &target(), limit, || at(now))
        .unwrap()
        .deliveries
}

#[derive(Debug, PartialEq, Eq)]
struct DeliveryRow {
    id: DeliveryId,
    state: String,
    attempt: i64,
    available: i64,
    token: Option<LeaseToken>,
    expiry: Option<i64>,
    owner: Option<String>,
    completed_at: Option<i64>,
    dead_letter: Option<String>,
    dead_lettered_at: Option<i64>,
}

impl DeliveryRow {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        let token = row.get::<_, Option<Vec<u8>>>(4)?.map(|value| {
            let uuid = uuid::Uuid::from_slice(&value).unwrap();
            LeaseToken::try_from_wire(&uuid.to_string()).unwrap()
        });
        Ok(Self {
            id: delivery_id_from_sql(row.get(0)?).unwrap(),
            state: row.get(1)?,
            attempt: row.get(2)?,
            available: row.get(3)?,
            token,
            expiry: row.get(5)?,
            owner: row.get(6)?,
            completed_at: row.get(7)?,
            dead_letter: row.get(8)?,
            dead_lettered_at: row.get(9)?,
        })
    }

    fn settlement(&self) -> LeaseSettlement {
        LeaseSettlement::new(namespace(), self.id, self.token.unwrap())
    }
}

fn rows(db: &Connection) -> Vec<DeliveryRow> {
    db.prepare(
        "SELECT id, state, attempt_count, available_at_unix_ms, lease_token,
        lease_expires_at_unix_ms, lease_owner_application, completed_at_unix_ms,
        dead_letter_reason, dead_lettered_at_unix_ms FROM deliveries ORDER BY id",
    )
    .unwrap()
    .query_map([], DeliveryRow::read)
    .unwrap()
    .collect::<rusqlite::Result<Vec<_>>>()
    .unwrap()
}

fn publish_job(store: &mut SqliteMessageStore, accepted: i64, ttl: Option<i64>) {
    let mut job = publication(jobs(), b"job", None);
    if let Some(ttl) = ttl {
        job = job.with_ttl(MessageTtl::try_from(u64::try_from(ttl).unwrap()).unwrap());
    }
    let PublishOutcome::Created(receipt) = store.publish(&namespace(), job).unwrap() else {
        panic!("expected a new job");
    };
    let id = i64::try_from(receipt.message_id().as_u64()).unwrap();
    store
        .connection
        .execute(
            "UPDATE messages SET accepted_at_unix_ms=?1, acceptance_expires_at_unix_ms=?1+ttl_ms WHERE id=?2",
            params![accepted, id],
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE deliveries SET available_at_unix_ms=?1 WHERE message_id=?2",
            params![accepted, id],
        )
        .unwrap();
}

pub(in crate::broker::store) fn run_child(path: &Path, point: CrashPoint) {
    let mut store = SqliteMessageStore::open(path).unwrap();
    let owner = access("worker-a");
    if point == CrashPoint::AfterReceiveCommit {
        assert_eq!(receive(&mut store, &owner, RESERVED_AT, 1).len(), 1);
    } else {
        let mut requests = rows(&store.connection)
            .iter()
            .map(DeliveryRow::settlement)
            .collect::<Vec<_>>();
        if env::var_os("SPOOL_TEST_MIXED_BATCH").is_some() {
            requests[1].token = LeaseToken::generate();
        }
        store
            .complete_batch_with_clock(&owner, &namespace(), &requests, || at(SETTLED_AT))
            .unwrap();
    }
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_recovers_persisted_leases() {
    for (attempt, ttl, reason) in [
        (1, false, None),
        (5, false, Some("max_attempts")),
        (5, true, Some("ttl_expired")),
    ] {
        for _ in 0..REPETITIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.db");
            let mut store = with_queue(&path);
            let owner_a = access("worker-a");
            let owner_b = access("worker-b");
            let accepted = if attempt == 1 { RESERVED_AT } else { 165_000 };
            publish_job(&mut store, accepted, ttl.then_some(TTL_EXPIRY - accepted));
            if attempt == 5 {
                for (index, now) in [165_000, 196_000, 228_000, 262_000].into_iter().enumerate() {
                    let delivery = receive(&mut store, &owner_a, now, 1).pop().unwrap();
                    assert_eq!(delivery.attempt_count().get(), index as u64 + 1);
                }
            }
            drop(store);

            let point = CrashPoint::AfterReceiveCommit;
            let mut child = CrashProcess::checkpoint_child(&path, point);
            child.wait_ready(point);
            let before = rows(&Connection::open(&path).unwrap());
            child.kill();
            let mut store = SqliteMessageStore::open(&path).unwrap();
            assert_database_integrity(&store.connection, LATEST_SCHEMA_VERSION);
            assert_eq!(rows(&store.connection), before);
            let leased = &before[0];
            let expiry = if ttl {
                TTL_EXPIRY
            } else {
                RESERVED_AT + 30_000
            };
            assert_eq!(
                (
                    leased.state.as_str(),
                    leased.attempt,
                    leased.expiry,
                    leased.owner.as_deref()
                ),
                ("leased", attempt, Some(expiry), Some("worker-a"))
            );
            let original = leased.settlement();
            assert!(receive(&mut store, &owner_b, expiry - 1, 1).is_empty());
            assert!(receive(&mut store, &owner_b, expiry, 1).is_empty());

            let recovered = rows(&store.connection).pop().unwrap();
            assert_eq!(recovered.attempt, attempt);
            assert!(
                recovered.token.is_none()
                    && recovered.owner.is_none()
                    && recovered.expiry.is_none()
            );
            if let Some(reason) = reason {
                assert_eq!(recovered.state, "dead_lettered");
                assert_eq!(recovered.dead_letter.as_deref(), Some(reason));
                assert_eq!(recovered.dead_lettered_at, Some(expiry));
                assert!(receive(&mut store, &owner_b, expiry + 60_000, 1).is_empty());
            } else {
                assert_eq!(
                    (recovered.state.as_str(), recovered.available),
                    ("available", expiry + 1_000)
                );
                assert!(receive(&mut store, &owner_b, expiry + 999, 1).is_empty());
                let next = receive(&mut store, &owner_b, expiry + 1_000, 1)
                    .pop()
                    .unwrap();
                assert_eq!(next.id(), original.delivery_id);
                assert_eq!(next.attempt_count().get(), 2);
                assert_ne!(next.lease().token(), original.token);
                let b = rows(&store.connection).pop().unwrap();
                assert_eq!(b.owner.as_deref(), Some("worker-b"));
                let now = || at(expiry + 1_001);
                assert!(matches!(
                    store.complete_with_clock(&owner_a, &original, now),
                    Err(StoreError::LeaseLost)
                ));
                assert!(matches!(
                    store.renew_with_clock(&owner_a, &original, now),
                    Err(StoreError::LeaseLost)
                ));
                assert!(matches!(
                    store.abandon_with_clock(&owner_a, &original, now),
                    Err(StoreError::LeaseLost)
                ));
                assert_eq!(rows(&store.connection), [b]);
                store
                    .complete_with_clock(
                        &owner_b,
                        &LeaseSettlement::new(namespace(), next.id(), next.lease().token()),
                        now,
                    )
                    .unwrap();
                assert!(receive(&mut store, &owner_b, expiry + 60_000, 1).is_empty());
            }
            assert_database_integrity(&store.connection, LATEST_SCHEMA_VERSION);
        }
        println!(
            "AfterReceiveCommit {}: {REPETITIONS}/{REPETITIONS} leases persisted and recovered",
            reason.unwrap_or("retry")
        );
    }
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_preserves_batch_complete_atomicity() {
    for (point, mixed) in [
        (CrashPoint::AfterFirstBatchComplete, false),
        (CrashPoint::AfterBatchCompleteCommit, false),
        (CrashPoint::AfterBatchCompleteCommit, true),
    ] {
        for _ in 0..REPETITIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.db");
            let mut store = with_queue(&path);
            for _ in 0..3 {
                publish_job(&mut store, RESERVED_AT, None);
            }
            let access = access("worker-a");
            assert_eq!(receive(&mut store, &access, RESERVED_AT, 3).len(), 3);
            let original = rows(&store.connection);
            drop(store);

            let mut child = CrashProcess::checkpoint_child_with(&path, point, |command| {
                if mixed {
                    command.env("SPOOL_TEST_MIXED_BATCH", "1");
                }
            });
            child.wait_ready(point);
            child.kill();

            let db = Connection::open(&path).unwrap();
            assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
            let recovered = rows(&db);
            assert_eq!(recovered.len(), 3);
            for (index, (before, after)) in original.iter().zip(&recovered).enumerate() {
                let outcome: String = db
                    .query_row(
                        "SELECT outcome FROM delivery_attempts WHERE delivery_id=?1 AND attempt=?2",
                        params![delivery_id_to_sql(after.id).unwrap(), after.attempt],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(outcome, after.state);
                if point == CrashPoint::AfterFirstBatchComplete || (mixed && index == 1) {
                    assert_eq!(after, before);
                } else {
                    assert_eq!(
                        (after.id, after.state.as_str(), after.attempt),
                        (before.id, "completed", before.attempt)
                    );
                    assert_eq!(after.completed_at, Some(SETTLED_AT));
                    assert!(
                        after.expiry.is_none() && after.token.is_none() && after.owner.is_none()
                    );
                }
            }
            drop(db);
            let mut store = SqliteMessageStore::open(&path).unwrap();
            assert!(receive(&mut store, &access, SETTLED_AT + 1, 3).is_empty());
        }
        println!(
            "{point:?} (mixed={mixed}): {REPETITIONS}/{REPETITIONS} correct settlement snapshots"
        );
    }
}
