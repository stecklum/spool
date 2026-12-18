use rusqlite::{Connection, Row, params, types::Value};
use serde::Serialize;
use std::sync::LazyLock;

use super::delivery_pause::TargetClock;
use crate::broker::scope::Scope;

// Keep the clock join indexed by delivery target. The same offset is used for
// classification, scheduling and projected deadlines in lists, details and aggregates.
pub(super) const PAUSE_JOIN: &str = "
    LEFT JOIN delivery_pause_periods p ON p.id=(
        SELECT period.id FROM delivery_pause_periods period
        WHERE period.namespace=d.namespace AND period.target_kind=d.target_kind
          AND period.target_name=d.target_name AND period.subscription_name IS d.subscription_name
          AND period.started_at_ms<=?1
        ORDER BY period.started_at_ms DESC, period.id DESC LIMIT 1
    )";
macro_rules! pause_offset {
    () => {
        "COALESCE(p.prior_paused_ms + (MIN(?1,COALESCE(p.resumed_at_ms,?1)) - p.started_at_ms),0)"
    };
}

pub(super) const PAUSED: &str = "p.id IS NOT NULL AND p.resumed_at_ms IS NULL";
// Project future deadlines normally. Work already ready before a pause has
// only been continuously available since the most recent resume.
pub(super) const AVAILABLE_AT: &str = concat!(
    "CASE WHEN d.state='available' AND (p.id IS NULL OR p.resumed_at_ms IS NOT NULL)",
    " AND (d.ordering_blocked=0 OR d.available_at_unix_ms>(?1-",
    pause_offset!(),
    "))",
    " THEN MAX(COALESCE(p.resumed_at_ms,0), MIN(d.available_at_unix_ms,9223372036854775807-",
    pause_offset!(),
    ")+",
    pause_offset!(),
    ") END"
);
pub(super) const WAIT_MS: &str = concat!(
    "CASE WHEN d.state='available' AND p.id IS NOT NULL AND p.resumed_at_ms IS NULL",
    " AND (d.ordering_blocked=0 OR d.available_at_unix_ms>(?1-",
    pause_offset!(),
    "))",
    " THEN MAX(d.available_at_unix_ms-(?1-",
    pause_offset!(),
    "),0) END"
);
pub(super) const TTL_REMAINING_MS: &str = concat!(
    "CASE WHEN d.state IN ('available','leased')",
    " THEN MIN(m.ttl_ms, MAX(d.message_expires_at_unix_ms-(?1-",
    pause_offset!(),
    "),0)) END"
);
pub(super) const EFFECTIVE_EXPIRY: &str = concat!(
    "CASE WHEN d.state IN ('available','leased') AND (p.id IS NULL OR p.resumed_at_ms IS NOT NULL)",
    " THEN MIN(d.message_expires_at_unix_ms,9223372036854775807-",
    pause_offset!(),
    ")+",
    pause_offset!(),
    " END"
);
pub(super) const NOT_REMOVED: &str = "NOT EXISTS (
    SELECT 1 FROM admin_redrives r WHERE r.source_delivery=d.id AND r.removed_at_ms IS NOT NULL
)";
pub(super) const EXPIRED_LEASE: &str = "d.state='leased' AND d.lease_expires_at_unix_ms<=?1";

// The same predicates drive the exclusive display status and the independent
// counters. Direct FILTERs avoid running the entire CASE for each aggregate.
struct Predicates {
    now: &'static str,
    ttl_due: String,
    ready: String,
    ordering_blocked: String,
    paused: String,
    delayed: String,
    scheduled: String,
}

impl Predicates {
    fn new(now: &'static str, paused: &str) -> Self {
        let eligible = format!(
            "d.state='available' AND d.attempt_count<d.retry_max_attempts
             AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms>({now}))"
        );
        let due = format!("d.available_at_unix_ms<=({now}) AND {eligible}");
        let delayed = format!("d.available_at_unix_ms>({now}) AND {eligible}");
        Self {
            now,
            ttl_due: format!(
                "d.state IN ('available','leased') AND d.message_expires_at_unix_ms<=({now})"
            ),
            ready: format!("NOT ({paused}) AND d.ordering_blocked=0 AND {due}"),
            paused: format!("({paused}) AND d.ordering_blocked=0 AND {due}"),
            ordering_blocked: format!("d.ordering_blocked=1 AND {due}"),
            scheduled: format!(
                "d.attempt_count=0 AND d.available_at_unix_ms=m.scheduled_at_unix_ms-d.pause_offset_at_publish_ms AND {delayed}"
            ),
            delayed,
        }
    }

    fn status(&self) -> String {
        format!("CASE
            WHEN {ttl_due} THEN 'ttl_due'
            WHEN {EXPIRED_LEASE} THEN 'expired_lease'
            WHEN d.state='available' AND d.attempt_count>=d.retry_max_attempts THEN 'attempts_exhausted'
            WHEN {scheduled} THEN 'scheduled'
            WHEN {delayed} THEN 'delayed'
            WHEN {ordering_blocked} THEN 'ordering_blocked'
            WHEN {paused} THEN 'paused'
            WHEN {ready} THEN 'ready'
            ELSE d.state END",
            ttl_due = self.ttl_due, scheduled = self.scheduled, delayed = self.delayed,
            paused = self.paused, ready = self.ready, ordering_blocked = self.ordering_blocked,
        )
    }

    fn aggregate(&self, pause_join: &str, conditions: &str, next_schedule: &str) -> String {
        format!(
            include_str!("scripts/select_target_statistics.sql"),
            ready = self.ready,
            ordering_blocked = self.ordering_blocked,
            delayed = self.delayed,
            expired_lease = EXPIRED_LEASE,
            not_removed = NOT_REMOVED,
            ttl_due = self.ttl_due,
            scheduled = self.scheduled,
            paused = self.paused,
            logical_now = self.now,
            pause_join = pause_join,
            conditions = conditions,
            next_schedule = next_schedule,
        )
    }
}

static SCOPED: LazyLock<Predicates> =
    LazyLock::new(|| Predicates::new(concat!("?1-", pause_offset!()), PAUSED));
pub(super) static EFFECTIVE: LazyLock<String> = LazyLock::new(|| SCOPED.status());

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct DeliveryCounts {
    pub(super) available: u64,
    pub(super) ready: u64,
    pub(super) ready_after_resume: u64,
    pub(super) ordering_blocked: u64,
    pub(super) delayed: u64,
    pub(super) scheduled: u64,
    pub(super) retry_delayed: u64,
    pub(super) leased: u64,
    pub(super) expired_leases: u64,
    pub(super) completed: u64,
    pub(super) dead_lettered: u64,
    pub(super) ttl_due: u64,
    pub(in crate::broker) oldest_ready_age_ms: Option<i64>,
}

impl DeliveryCounts {
    pub(in crate::broker) fn by_state(&self) -> [(&'static str, u64); 12] {
        [
            ("available", self.available),
            ("ready", self.ready),
            ("ready_after_resume", self.ready_after_resume),
            ("delayed", self.delayed),
            ("scheduled", self.scheduled),
            ("retry_delayed", self.retry_delayed),
            ("leased", self.leased),
            ("expired_leases", self.expired_leases),
            ("completed", self.completed),
            ("dead_lettered", self.dead_lettered),
            ("ttl_due", self.ttl_due),
            ("ordering_blocked", self.ordering_blocked),
        ]
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct Summary {
    #[serde(flatten)]
    pub(super) counts: DeliveryCounts,
    pub(super) pending: u64,
    pub(super) oldest_ms: Option<i64>,
    next_scheduled_at_ms: Option<i64>,
    next_scheduled_in_ms: Option<i64>,
}

fn read(row: &Row<'_>, now: i64) -> rusqlite::Result<Summary> {
    let count = |index: usize| row.get::<_, i64>(index).map(|value| value as u64);
    let available = count(0)?;
    let leased = count(3)?;
    let delayed = count(2)?;
    let scheduled = count(8)?;
    Ok(Summary {
        counts: DeliveryCounts {
            available,
            leased,
            ready: count(1)?,
            retry_delayed: delayed - scheduled,
            delayed,
            scheduled,
            expired_leases: count(4)?,
            completed: count(5)?,
            dead_lettered: count(6)?,
            ttl_due: count(7)?,
            oldest_ready_age_ms: row.get(9)?,
            ready_after_resume: count(10)?,
            ordering_blocked: count(14)?,
        },
        pending: available + leased,
        oldest_ms: row
            .get::<_, Option<i64>>(11)?
            .map(|t| now.saturating_sub(t).max(0)),
        next_scheduled_at_ms: row.get(12)?,
        next_scheduled_in_ms: row.get(13)?,
    })
}

// Monitoring only needs counts and ages. Bind the target clock once and
// avoid the per-delivery pause join and schedule projection used by the console.
static TARGET: LazyLock<String> = LazyLock::new(|| {
    Predicates::new("?6", "?7").aggregate(
        "",
        "AND d.namespace=?2 AND d.target_kind=?3 AND d.target_name=?4 AND d.subscription_name IS ?5",
        "NULL, NULL",
    )
});

pub(super) fn target_counts(
    db: &Connection,
    namespace: &str,
    kind: &str,
    name: &str,
    subscription: Option<&str>,
    clock: TargetClock,
) -> rusqlite::Result<Summary> {
    db.prepare_cached(&TARGET)?.query_row(
        params![
            clock.wall_ms,
            namespace,
            kind,
            name,
            subscription,
            clock.logical_ms(),
            clock.paused
        ],
        |row| read(row, clock.wall_ms),
    )
}

pub(super) fn scope_counts(db: &Connection, now: i64, scope: &Scope) -> rusqlite::Result<Summary> {
    let mut values = vec![Value::Integer(now)];
    let conditions = scope.conditions("d", &mut values);
    let next_schedule = format!(
        "min({AVAILABLE_AT}) FILTER (WHERE {scheduled}), min({WAIT_MS}) FILTER (WHERE {scheduled})",
        scheduled = SCOPED.scheduled,
    );
    let sql = SCOPED.aggregate(PAUSE_JOIN, &conditions, &next_schedule);
    db.prepare_cached(&sql)?
        .query_row(rusqlite::params_from_iter(values), |row| read(row, now))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CatalogCounts {
    pending: i64,
    dead_lettered: i64,
}

// A resource page only needs inventory totals. Keep the state-specific indexes
// usable without joining message bodies or evaluating the target clock.
pub(super) fn catalog_counts(db: &Connection, scope: &Scope) -> rusqlite::Result<CatalogCounts> {
    let mut values = Vec::new();
    let conditions = scope.conditions("d", &mut values);
    db.query_row(
        &format!(
            "SELECT
            (SELECT count(*) FROM deliveries d WHERE d.state='available'{conditions}) +
            (SELECT count(*) FROM deliveries d WHERE d.state='leased'{conditions}),
            (SELECT count(*) FROM deliveries d WHERE d.state='dead_lettered'{conditions}
             AND {NOT_REMOVED})"
        ),
        rusqlite::params_from_iter(values),
        |row| {
            Ok(CatalogCounts {
                pending: row.get(0)?,
                dead_lettered: row.get(1)?,
            })
        },
    )
}
