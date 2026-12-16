use super::{NamespaceAccess, ReadError, Reader, now_ms};
use crate::broker::scope::messages::{MessageFilter, MessagePage};
use crate::broker::store::projection::{
    AVAILABLE_AT, EFFECTIVE, EFFECTIVE_EXPIRY, EXPIRED_LEASE, NOT_REMOVED, PAUSE_JOIN, PAUSED,
    TTL_REMAINING_MS, WAIT_MS,
};
use crate::broker::store::{history::DeliveryHistory, scope::push};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

#[cfg(test)]
mod tests;

impl Reader {
    pub(in crate::broker) async fn messages(
        &self,
        query: MessageFilter,
        allowed: NamespaceAccess,
    ) -> Result<MessageList, ReadError> {
        self.read(move |db| messages(db, query, allowed.into_sql_filter()))
            .await
    }

    pub(in crate::broker) async fn message(
        &self,
        id: i64,
        payload: bool,
        before: i64,
        allowed: NamespaceAccess,
    ) -> Result<Option<MessageDetail>, ReadError> {
        self.read(move |db| message(db, id, payload, before, allowed.into_sql_filter()))
            .await
    }

    pub(in crate::broker) async fn delivery_history(
        &self,
        namespace: String,
        id: i64,
    ) -> Result<Option<DeliveryWithHistory>, ReadError> {
        self.read(move |db| delivery_history(db, &namespace, id))
            .await
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct MessageList {
    items: Vec<MessageRow>,
    next_before: Option<String>,
    sampled_at_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct MessageDetail {
    message_id: String,
    namespace: String,
    subject: String,
    content_type: String,
    headers: Vec<(String, String)>,
    accepted_at_ms: i64,
    expires_at_ms: Option<i64>,
    ttl_ms: Option<i64>,
    correlation_id: Option<String>,
    deduplication_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ordering_key: Option<String>,
    payload_base64: Option<String>,
    scheduled_at_ms: Option<i64>,
    deliveries: Vec<DeliveryRow>,
    next_before: Option<String>,
}

#[derive(Serialize)]
pub(in crate::broker) struct DeliveryWithHistory {
    #[serde(flatten)]
    delivery: DeliveryRow,
    history: DeliveryHistory,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MessageRow {
    message_id: String,
    subject: String,
    content_type: String,
    accepted_at_ms: i64,
    expires_at_ms: Option<i64>,
    bytes: i64,
    namespace: String,
    delivery_id: Option<String>,
    attempt: Option<i64>,
    max_attempts: Option<u8>,
    state: Option<String>,
    lease_expires_at_ms: Option<i64>,
    target: String,
    subscription: Option<String>,
    reason: Option<String>,
    delivery_count: Option<i64>,
    available_at_ms: Option<i64>,
    dead_lettered_at_ms: Option<i64>,
    redrive_message_id: Option<String>,
    redrive_delivery_id: Option<String>,
    status: String,
    scheduled_at_ms: Option<i64>,
    delivery_paused: Option<bool>,
    available_in_ms: Option<i64>,
    ttl_remaining_ms: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DeliveryRow {
    id: String,
    kind: String,
    target: String,
    subscription: Option<String>,
    state: String,
    attempt: i64,
    max_attempts: u8,
    available_at_ms: Option<i64>,
    lease_expires_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
    reason: Option<String>,
    dead_lettered_at_ms: Option<i64>,
    lease_owner: Option<String>,
    removed_at_ms: Option<i64>,
    status: String,
    delivery_paused: bool,
    available_in_ms: Option<i64>,
    expires_at_ms: Option<i64>,
    ttl_remaining_ms: Option<i64>,
}

fn messages(
    db: &mut Connection,
    query: MessageFilter,
    allowed_namespaces: Option<String>,
) -> rusqlite::Result<MessageList> {
    let page = query.page;
    let effective = EFFECTIVE.as_str();
    let topics = query.scope.kind.as_deref() == Some("topic");
    let now = now_ms();
    let mut values = vec![now.into()];
    let schedule_order = if topics {
        "m.scheduled_at_unix_ms"
    } else {
        "d.available_at_unix_ms"
    };
    let (select, source, table, row_id) = if topics {
        (
            "m.id, m.subject, m.content_type, m.accepted_at_unix_ms, m.expires_at_unix_ms,
          length(m.payload), m.namespace, NULL, NULL, NULL, NULL, m.target_name, NULL, NULL,
          (SELECT count(*) FROM deliveries WHERE message_id=m.id), NULL, NULL, NULL, NULL,
          'published', m.scheduled_at_unix_ms, NULL, NULL, NULL",
            "messages m",
            "m",
            "m.id",
        )
    } else {
        (
            "",
            "deliveries d JOIN messages m ON m.id=d.message_id
          LEFT JOIN admin_redrives r ON r.source_delivery=d.id",
            "d",
            "d.id",
        )
    };
    let mut sql = if topics {
        format!("SELECT {select}, {schedule_order}, NULL FROM {source} WHERE ?1>=0")
    } else {
        format!("SELECT m.id,m.subject,m.content_type,m.accepted_at_unix_ms,{EFFECTIVE_EXPIRY},
         length(m.payload),m.namespace,d.id,d.attempt_count,d.state,d.lease_expires_at_unix_ms,
         d.target_name,d.subscription_name,d.dead_letter_reason,NULL,{AVAILABLE_AT},
         d.dead_lettered_at_unix_ms,r.message_id,r.delivery_id,{effective},m.scheduled_at_unix_ms,
         ({PAUSED}),{WAIT_MS},{TTL_REMAINING_MS},{schedule_order},d.retry_max_attempts FROM {source} {PAUSE_JOIN} WHERE ?1>=0")
    };
    match page {
        MessagePage::DeadLettered { before } => {
            sql.push_str(" AND d.state='dead_lettered' AND d.dead_lettered_at_unix_ms IS NOT NULL AND r.removed_at_ms IS NULL");
            if let Some((time, id)) = before {
                let time = push(&mut values, time);
                let id = push(&mut values, id);
                sql.push_str(&format!(
                    " AND (d.dead_lettered_at_unix_ms,d.id)<(?{time},?{id})"
                ));
            }
        }
        MessagePage::Newest { before } => {
            let cursor = push(&mut values, before);
            sql.push_str(&format!(" AND {row_id}<?{cursor}"));
        }
        MessagePage::Scheduled { after } => {
            if topics {
                // A subscription may still be waiting past the original schedule.
                sql.push_str(" AND m.scheduled_at_unix_ms IS NOT NULL");
            }
            if let Some((time, id)) = after {
                let time = push(&mut values, time);
                let id = push(&mut values, id);
                sql.push_str(&format!(" AND ({schedule_order},{row_id})>(?{time},?{id})"));
            }
        }
    }
    if !topics && !matches!(page, MessagePage::DeadLettered { .. }) {
        sql.push_str(" AND (d.state<>'dead_lettered' OR r.removed_at_ms IS NULL)");
    }
    sql.push_str(&query.scope.conditions(table, &mut values));
    if let Some(allowed) = allowed_namespaces {
        let allowed = push(&mut values, allowed);
        sql.push_str(&format!(
            " AND {table}.namespace IN (SELECT value FROM json_each(?{allowed}))"
        ));
    }
    if let Some(id) = query.id {
        sql.push_str(&format!(" AND {row_id}=?{}", push(&mut values, id)));
    }
    if let Some(subject) = query.subject.filter(|subject| !subject.is_empty()) {
        let length = subject.chars().count() as i64;
        let length = push(&mut values, length);
        sql.push_str(&format!(
            " AND substr(m.subject,1,?{length})=?{}",
            push(&mut values, subject)
        ));
    }
    if let Some(state) = query
        .state
        .filter(|_| !matches!(page, MessagePage::DeadLettered { .. }))
    {
        let matches_state = match state.as_str() {
            "available" | "leased" | "completed" | "dead_lettered" => {
                format!("d.state=?{}", push(&mut values, state))
            }
            // Expose the partial receive index predicate outside the CASE.
            "scheduled" => {
                format!("d.state='available' AND d.attempt_count=0 AND ({effective})='scheduled'")
            }
            "delayed" => format!("({effective}) IN ('scheduled','delayed')"),
            "expired_lease" => EXPIRED_LEASE.to_owned(),
            "retry_delayed" => format!("({effective})='delayed'"),
            _ => format!("({effective})=?{}", push(&mut values, state)),
        };
        if topics {
            sql.push_str(&format!(" AND EXISTS (SELECT 1 FROM deliveries d {PAUSE_JOIN} WHERE d.message_id=m.id AND ({matches_state}) AND (d.state<>'dead_lettered' OR {NOT_REMOVED}))"));
        } else {
            sql.push_str(&format!(" AND ({matches_state})"));
        }
    }
    let time_field = if matches!(page, MessagePage::DeadLettered { .. }) {
        "d.dead_lettered_at_unix_ms"
    } else {
        "m.accepted_at_unix_ms"
    };
    if let Some(from) = query.from_ms {
        sql.push_str(&format!(" AND {time_field}>=?{}", push(&mut values, from)));
    }
    if let Some(to) = query.to_ms {
        sql.push_str(&format!(" AND {time_field}<=?{}", push(&mut values, to)));
    }
    let limit = query.limit;
    let order = match page {
        MessagePage::DeadLettered { .. } => "d.dead_lettered_at_unix_ms DESC, d.id DESC".to_owned(),
        MessagePage::Newest { .. } => format!("{row_id} DESC"),
        MessagePage::Scheduled { .. } => format!("{schedule_order} ASC, {row_id} ASC"),
    };
    sql.push_str(&format!(
        " ORDER BY {order} LIMIT ?{}",
        push(&mut values, (limit + 1) as i64)
    ));
    let mut statement = db.prepare(&sql)?;
    let mut items = statement
        .query_map(rusqlite::params_from_iter(values), |row| {
            let message = row.get::<_, i64>(0)?;
            let delivery = row.get::<_, Option<i64>>(7)?;
            let schedule: Option<i64> = row.get(20)?;
            let id = delivery.unwrap_or(message);
            let cursor = match page {
                MessagePage::DeadLettered { .. } => format!("d:{}:{id}", row.get::<_, i64>(16)?),
                MessagePage::Newest { .. } => id.to_string(),
                MessagePage::Scheduled { .. } => format!("s:{}:{id}", row.get::<_, i64>(24)?),
            };
            Ok((
                cursor,
                MessageRow {
                    message_id: message.to_string(),
                    subject: row.get(1)?,
                    content_type: row.get(2)?,
                    accepted_at_ms: row.get(3)?,
                    expires_at_ms: row.get(4)?,
                    bytes: row.get(5)?,
                    namespace: row.get(6)?,
                    delivery_id: delivery.map(|id| id.to_string()),
                    attempt: row.get(8)?,
                    max_attempts: row.get(25)?,
                    state: row.get(9)?,
                    lease_expires_at_ms: row.get(10)?,
                    target: row.get(11)?,
                    subscription: row.get(12)?,
                    reason: row.get(13)?,
                    delivery_count: row.get(14)?,
                    available_at_ms: row.get(15)?,
                    dead_lettered_at_ms: row.get(16)?,
                    redrive_message_id: row.get::<_, Option<i64>>(17)?.map(|id| id.to_string()),
                    redrive_delivery_id: row.get::<_, Option<i64>>(18)?.map(|id| id.to_string()),
                    status: row.get(19)?,
                    scheduled_at_ms: schedule,
                    delivery_paused: row.get(21)?,
                    available_in_ms: row.get(22)?,
                    ttl_remaining_ms: row.get(23)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if items.len() > limit {
        items.pop();
        items.last().map(|(cursor, _)| cursor.clone())
    } else {
        None
    };
    Ok(MessageList {
        items: items.into_iter().map(|(_, value)| value).collect(),
        next_before: next,
        sampled_at_ms: now,
    })
}

fn message(
    db: &mut Connection,
    id: i64,
    payload: bool,
    before: i64,
    allowed_namespaces: Option<String>,
) -> rusqlite::Result<Option<MessageDetail>> {
    let tx = db.transaction()?;
    let sql = if payload {
        "SELECT namespace, subject, content_type, headers_json, accepted_at_unix_ms, expires_at_unix_ms,
          ttl_ms, correlation_id, deduplication_key, payload, scheduled_at_unix_ms, ordering_key FROM messages WHERE id=?1
          AND (?2 IS NULL OR namespace IN (SELECT value FROM json_each(?2)))"
    } else {
        "SELECT namespace, subject, content_type, headers_json, accepted_at_unix_ms, expires_at_unix_ms,
          ttl_ms, correlation_id, deduplication_key, NULL, scheduled_at_unix_ms, ordering_key FROM messages WHERE id=?1
          AND (?2 IS NULL OR namespace IN (SELECT value FROM json_each(?2)))"
    };
    let detail = tx
        .query_row(sql, params![id, allowed_namespaces], |row| {
            let encoded = row
                .get::<_, Option<Vec<u8>>>(9)?
                .map(|bytes| STANDARD.encode(bytes));
            let headers = serde_json::from_str(&row.get::<_, String>(3)?).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            Ok(MessageDetail {
                message_id: id.to_string(),
                namespace: row.get(0)?,
                subject: row.get(1)?,
                content_type: row.get(2)?,
                headers,
                accepted_at_ms: row.get(4)?,
                expires_at_ms: row.get(5)?,
                ttl_ms: row.get(6)?,
                correlation_id: row.get(7)?,
                deduplication_key: row.get(8)?,
                payload_base64: encoded,
                scheduled_at_ms: row.get(10)?,
                ordering_key: row.get(11)?,
                deliveries: Vec::new(),
                next_before: None,
            })
        })
        .optional()?;
    let Some(mut detail) = detail else {
        return Ok(None);
    };
    {
        let mut items = delivery_rows(
            &tx,
            "d.message_id=?2 AND d.id<?3 ORDER BY d.id DESC LIMIT 101",
            params![now_ms(), id, before],
        )?;
        let next = if items.len() == 101 {
            items.pop();
            items.last().map(|row| row.id.clone())
        } else {
            None
        };
        detail.deliveries = items;
        detail.next_before = next;
    }
    tx.commit()?;
    Ok(Some(detail))
}

// Use the same broker clock and pause-aware state projection for a history
// refresh and the initial message page. Read both parts in one snapshot.
fn delivery_history(
    db: &mut Connection,
    namespace: &str,
    id: i64,
) -> rusqlite::Result<Option<DeliveryWithHistory>> {
    let tx = db.transaction()?;
    let Some(delivery) = delivery_rows(
        &tx,
        "d.namespace=?2 AND d.id=?3",
        params![now_ms(), namespace, id],
    )?
    .pop() else {
        return Ok(None);
    };
    let history = crate::broker::store::history::delivery(&tx, namespace, id)?;
    tx.commit()?;
    Ok(Some(DeliveryWithHistory { delivery, history }))
}

fn delivery_rows(
    tx: &Connection,
    filter: &'static str,
    bindings: impl rusqlite::Params,
) -> rusqlite::Result<Vec<DeliveryRow>> {
    let effective = EFFECTIVE.as_str();
    let mut statement = tx.prepare(&format!(
        "SELECT d.id,d.target_kind,d.target_name,d.subscription_name,d.state,d.attempt_count,
            {AVAILABLE_AT},d.lease_expires_at_unix_ms,d.completed_at_unix_ms,d.dead_letter_reason,
            d.dead_lettered_at_unix_ms,d.lease_owner_application,r.removed_at_ms,({effective}),
            ({PAUSED}), {WAIT_MS}, {EFFECTIVE_EXPIRY}, {TTL_REMAINING_MS}, d.retry_max_attempts
            FROM deliveries d JOIN messages m ON m.id=d.message_id
            LEFT JOIN admin_redrives r ON r.source_delivery=d.id {PAUSE_JOIN}
            WHERE {filter}",
    ))?;
    statement
        .query_map(bindings, |row| {
            Ok(DeliveryRow {
                id: row.get::<_, i64>(0)?.to_string(),
                kind: row.get(1)?,
                target: row.get(2)?,
                subscription: row.get(3)?,
                state: row.get(4)?,
                attempt: row.get(5)?,
                max_attempts: row.get(18)?,
                available_at_ms: row.get(6)?,
                lease_expires_at_ms: row.get(7)?,
                completed_at_ms: row.get(8)?,
                reason: row.get(9)?,
                dead_lettered_at_ms: row.get(10)?,
                lease_owner: row.get(11)?,
                removed_at_ms: row.get(12)?,
                status: row.get(13)?,
                delivery_paused: row.get(14)?,
                available_in_ms: row.get(15)?,
                expires_at_ms: row.get(16)?,
                ttl_remaining_ms: row.get(17)?,
            })
        })?
        .collect()
}
