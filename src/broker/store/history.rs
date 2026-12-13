use super::retry_policy::RetrySettings;
use super::{EntityName, StoreError, actor::MessageStoreHandle};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;

const _: () = assert!(crate::broker::retry::ATTEMPT_LIMIT == 10);

#[derive(Clone, Copy)]
pub(in crate::broker) enum Transport {
    Http,
    Webhook,
    #[cfg(all(unix, feature = "amqp"))]
    Amqp,
}

pub(super) fn reserve(
    tx: &Transaction<'_>,
    id: i64,
    attempt: i64,
    now: i64,
    expires: i64,
    owner: Option<&str>,
    transport: Transport,
) -> rusqlite::Result<()> {
    let source = match transport {
        Transport::Http => "http",
        Transport::Webhook => "webhook",
        #[cfg(all(unix, feature = "amqp"))]
        Transport::Amqp => "amqp",
    };
    tx.prepare_cached(
        "INSERT INTO delivery_attempts(delivery_id,attempt,started_at_ms,application,transport,lease_expires_at_ms,outcome)
         VALUES (?1,?2,?3,?4,?5,?6,'leased')
         ON CONFLICT(delivery_id,attempt) DO UPDATE SET
         started_at_ms=excluded.started_at_ms, application=excluded.application,
         transport=excluded.transport, lease_expires_at_ms=excluded.lease_expires_at_ms,
         outcome='leased', finished_at_ms=NULL",
    )?.execute(params![id, attempt, now, owner, source, expires])?;
    Ok(())
}

pub(super) fn renew(tx: &Transaction<'_>, id: i64, expires: i64) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "UPDATE delivery_attempts SET renewals=renewals+1, lease_expires_at_ms=?2
        WHERE delivery_id=?1 AND outcome='leased'",
    )?
    .execute(params![id, expires])?;
    Ok(())
}

#[cfg(all(unix, feature = "amqp"))]
pub(super) fn release(tx: &Transaction<'_>, id: i64, now: i64) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "UPDATE delivery_attempts SET outcome='released', releases=releases+1,
        last_release_ms=?2, finished_at_ms=?2 WHERE delivery_id=?1 AND outcome='leased'",
    )?
    .execute(params![id, now])?;
    Ok(())
}

pub(super) fn fail(
    tx: &Transaction<'_>,
    id: i64,
    attempt: i64,
    finished: i64,
    reason: &'static str,
    delay: Option<i64>,
) -> rusqlite::Result<()> {
    let outcome = if delay.is_some() {
        "retry"
    } else {
        "dead_lettered"
    };
    tx.prepare_cached(
        "UPDATE delivery_attempts SET outcome=?3, finished_at_ms=?4, failure=?5, retry_delay_ms=?6
        WHERE delivery_id=?1 AND attempt=?2",
    )?
    .execute(params![id, attempt, outcome, finished, reason, delay])?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(in crate::broker) enum Lookup {
    Message { id: i64, before: Option<i64> },
    Delivery(i64),
}

impl Lookup {
    pub(in crate::broker) fn valid(self) -> bool {
        match self {
            Self::Message { id, before } => id > 0 && before.is_none_or(|cursor| cursor > 0),
            Self::Delivery(id) => id > 0,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct MessageHistory {
    namespace: String,
    message_id: String,
    target_kind: String,
    target: String,
    accepted_at_ms: i64,
    scheduled_at_ms: Option<i64>,
    deliveries: Vec<DeliveryHistory>,
    next_before: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DeliveryHistory {
    delivery_id: String,
    subscription: Option<String>,
    state: String,
    attempt_count: i64,
    completed_at_ms: Option<i64>,
    dead_letter_reason: Option<String>,
    dead_lettered_at_ms: Option<i64>,
    removed_at_ms: Option<i64>,
    redriven_from: Option<RedriveLink>,
    redriven_to: Option<RedriveLink>,
    partial: bool,
    retry_policy: RetrySettings,
    attempts: Vec<Attempt>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RedriveLink {
    message_id: String,
    delivery_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Attempt {
    attempt: i64,
    started_at_ms: Option<i64>,
    application: Option<String>,
    transport: Option<String>,
    lease_expires_at_ms: i64,
    renewals: i64,
    releases: i64,
    last_release_ms: Option<i64>,
    finished_at_ms: Option<i64>,
    outcome: String,
    failure: Option<String>,
    retry_delay_ms: Option<i64>,
}

impl MessageStoreHandle {
    pub(in crate::broker) async fn history(
        &self,
        namespace: EntityName,
        lookup: Lookup,
    ) -> Result<Option<MessageHistory>, StoreError> {
        self.execute_on_worker("delivery_history", move |store| {
            read(&mut store.connection, namespace.as_str(), lookup).map_err(StoreError::Read)
        })
        .await
    }
}

// One snapshot for message metadata, fan-out and attempts. Reads are bounded
// to ten deliveries and at most one hundred attempts, including on the control socket.
pub(in crate::broker) fn read(
    db: &mut Connection,
    namespace: &str,
    lookup: Lookup,
) -> rusqlite::Result<Option<MessageHistory>> {
    let tx = db.transaction()?;
    let (message_id, before) = match lookup {
        Lookup::Message { id, before } => (id, before),
        Lookup::Delivery(id) => {
            let Some(message_id) = tx
                .query_row(
                    "SELECT message_id FROM deliveries WHERE id=?1 AND namespace=?2",
                    params![id, namespace],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?
            else {
                return Ok(None);
            };
            (message_id, None)
        }
    };
    let Some((kind, target, accepted, scheduled)) = tx
        .query_row(
            "SELECT target_kind, target_name, accepted_at_unix_ms, scheduled_at_unix_ms
             FROM messages WHERE namespace=?1 AND id=?2",
            params![namespace, message_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    let mut ids = match lookup {
        Lookup::Delivery(id) => vec![id],
        Lookup::Message { .. } => {
            // Constrain the full deliveries_by_message prefix for ordered rowid seeks.
            let mut query = tx.prepare_cached(
                "SELECT id FROM deliveries WHERE message_id=?1 AND namespace=?2
                AND target_kind=?3 AND target_name=?4 AND id<=?5 ORDER BY id DESC LIMIT 11",
            )?;
            query
                .query_map(
                    params![
                        message_id,
                        namespace,
                        kind,
                        target,
                        before.map_or(i64::MAX, |value| value - 1)
                    ],
                    |r| r.get::<_, i64>(0),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?
        }
    };
    let next = if ids.len() > 10 {
        ids.pop();
        ids.last().map(i64::to_string)
    } else {
        None
    };
    let deliveries = ids
        .into_iter()
        .map(|id| delivery(&tx, namespace, id))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.commit()?;
    Ok(Some(MessageHistory {
        namespace: namespace.to_owned(),
        message_id: message_id.to_string(),
        target_kind: kind,
        target,
        accepted_at_ms: accepted,
        scheduled_at_ms: scheduled,
        deliveries,
        next_before: next,
    }))
}

pub(super) fn delivery(
    tx: &Transaction<'_>,
    namespace: &str,
    id: i64,
) -> rusqlite::Result<DeliveryHistory> {
    let mut query = tx.prepare_cached(
        "SELECT attempt, started_at_ms, application, transport, lease_expires_at_ms,
        renewals, releases, last_release_ms, finished_at_ms, outcome, failure, retry_delay_ms
        FROM delivery_attempts WHERE delivery_id=?1 ORDER BY attempt DESC",
    )?;
    let attempts = query
        .query_map([id], |row| {
            Ok(Attempt {
                attempt: row.get(0)?,
                started_at_ms: row.get(1)?,
                application: row.get(2)?,
                transport: row.get(3)?,
                lease_expires_at_ms: row.get(4)?,
                renewals: row.get(5)?,
                releases: row.get(6)?,
                last_release_ms: row.get(7)?,
                finished_at_ms: row.get(8)?,
                outcome: row.get(9)?,
                failure: row.get(10)?,
                retry_delay_ms: row.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.prepare_cached("SELECT d.subscription_name,d.state,d.attempt_count,d.completed_at_unix_ms,
        d.dead_letter_reason,d.dead_lettered_at_unix_ms,forward.removed_at_ms,
        original.message_id,original.id,copy.message_id,copy.id,
        d.id <= (SELECT last_id FROM delivery_history_boundary),
        d.retry_initial_delay_ms,d.retry_multiplier_tenths,d.retry_max_delay_ms,d.retry_max_attempts
        FROM deliveries d
        LEFT JOIN admin_redrives forward ON forward.source_delivery=d.id
        LEFT JOIN deliveries copy ON copy.id=forward.delivery_id AND copy.namespace=d.namespace
        LEFT JOIN admin_redrives back ON back.delivery_id=d.id
        LEFT JOIN deliveries original ON original.id=back.source_delivery AND original.namespace=d.namespace
        WHERE d.id=?1 AND d.namespace=?2")?
        .query_row(params![id, namespace], |row| {
            let link = |index: usize| -> rusqlite::Result<Option<RedriveLink>> {
                let Some(message) = row.get::<_, Option<i64>>(index)? else {
                    return Ok(None);
                };
                Ok(Some(RedriveLink {
                    message_id:message.to_string(),delivery_id:row.get::<_,i64>(index+1)?.to_string(),
                }))
            };
            Ok(DeliveryHistory{
                delivery_id:id.to_string(),subscription:row.get(0)?,state:row.get(1)?,attempt_count:row.get(2)?,
                completed_at_ms:row.get(3)?,dead_letter_reason:row.get(4)?,dead_lettered_at_ms:row.get(5)?,
                removed_at_ms:row.get(6)?,redriven_from:link(7)?,redriven_to:link(9)?,partial:row.get(11)?,
                retry_policy:super::retry_policy::from_row(row,12)?.into(),attempts,
            })
        })
}
