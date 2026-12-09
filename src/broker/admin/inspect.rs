use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::{AdminError, now_ms, valid_name};

pub(super) mod catalog;
pub(super) mod keys;

#[derive(Clone)]
pub(super) struct Reader {
    path: PathBuf,
    slots: Arc<Semaphore>,
}

impl Reader {
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
            slots: Arc::new(Semaphore::new(2)),
        }
    }

    pub(super) async fn read<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, AdminError> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdminError::Busy)?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut connection =
                Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            connection.busy_timeout(Duration::from_millis(100))?;
            let deadline = Instant::now() + Duration::from_secs(1);
            connection.progress_handler(1_000, Some(move || Instant::now() >= deadline))?;
            work(&mut connection)
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
        .map_err(|error| {
            if matches!(
                error.sqlite_error_code(),
                Some(
                    rusqlite::ErrorCode::OperationInterrupted
                        | rusqlite::ErrorCode::DatabaseBusy
                        | rusqlite::ErrorCode::DatabaseLocked
                )
            ) {
                AdminError::Busy
            } else {
                tracing::warn!(category = "admin_read", "Administrative read failed");
                AdminError::Unavailable
            }
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Scope {
    pub namespace: Option<String>,
    pub kind: Option<String>,
    pub name: Option<String>,
    pub subscription: Option<String>,
}

impl Scope {
    pub(super) fn validate(&self) -> Result<(), AdminError> {
        if self
            .namespace
            .as_deref()
            .is_some_and(|name| !valid_name(name))
            || self.name.as_deref().is_some_and(|name| !valid_name(name))
            || self
                .subscription
                .as_deref()
                .is_some_and(|name| !valid_name(name))
        {
            return Err(AdminError::Invalid("Invalid namespace or target name."));
        }
        match (
            self.kind.as_deref(),
            &self.namespace,
            &self.name,
            &self.subscription,
        ) {
            (None, _, None, None)
            | (Some("queue" | "topic"), Some(_), Some(_), None)
            | (Some("subscription"), Some(_), Some(_), Some(_)) => Ok(()),
            _ => Err(AdminError::Invalid(
                "Select a namespace and a valid target.",
            )),
        }
    }

    pub(super) fn key(&self) -> String {
        match (&self.namespace, &self.kind, &self.name, &self.subscription) {
            (Some(ns), Some(kind), Some(name), Some(sub)) => format!("{ns}/{kind}/{name}/{sub}"),
            (Some(ns), Some(kind), Some(name), _) => format!("{ns}/{kind}/{name}"),
            (Some(ns), _, _, _) => format!("{ns}/all"),
            _ => "broker".into(),
        }
    }

    pub(super) fn exists(&self, db: &Connection) -> rusqlite::Result<bool> {
        let sql = match self.kind.as_deref() {
            Some("queue") => "SELECT 1 FROM queues WHERE namespace=?1 AND name=?2",
            Some("topic") => "SELECT 1 FROM topics WHERE namespace=?1 AND name=?2",
            Some("subscription") => {
                "SELECT 1 FROM subscriptions WHERE namespace=?1 AND topic_name=?2 AND name=?3"
            }
            _ if self.namespace.is_some() => "SELECT 1 FROM namespaces WHERE name=?1",
            _ => return Ok(true),
        };
        let values = self
            .namespace
            .iter()
            .chain(&self.name)
            .chain(&self.subscription);
        db.query_row(sql, rusqlite::params_from_iter(values), |_| Ok(()))
            .optional()
            .map(|found| found.is_some())
    }

    fn conditions(&self, alias: &str, values: &mut Vec<rusqlite::types::Value>) -> String {
        let mut sql = String::new();
        if let Some(namespace) = &self.namespace {
            sql.push_str(&format!(
                " AND {alias}.namespace=?{}",
                push(values, namespace.clone())
            ));
        }
        if let Some(kind) = &self.kind {
            let kind = if kind == "subscription" {
                "topic"
            } else {
                kind.as_str()
            };
            sql.push_str(&format!(
                " AND {alias}.target_kind=?{}",
                push(values, kind.to_owned())
            ));
        }
        if let Some(name) = &self.name {
            sql.push_str(&format!(
                " AND {alias}.target_name=?{}",
                push(values, name.clone())
            ));
        }
        if let Some(subscription) = &self.subscription {
            sql.push_str(&format!(
                " AND {alias}.subscription_name=?{}",
                push(values, subscription.clone())
            ));
        }
        sql
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct MessageQuery {
    #[serde(flatten)]
    pub scope: Scope,
    pub before: Option<String>,
    pub sort: Option<MessageSort>,
    #[serde(default, deserialize_with = "super::query_number")]
    pub limit: Option<usize>,
    #[serde(default, deserialize_with = "super::query_number")]
    pub id: Option<i64>,
    pub subject: Option<String>,
    pub state: Option<String>,
    #[serde(default, deserialize_with = "super::query_number")]
    pub from_ms: Option<i64>,
    #[serde(default, deserialize_with = "super::query_number")]
    pub to_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum MessageSort {
    DeadLettered,
}

pub(super) enum MessagePage {
    DeadLettered { before: Option<(i64, i64)> },
    Newest { before: i64 },
    Scheduled { after: Option<(i64, i64)> },
}

fn positive_number(input: &str) -> Option<i64> {
    input.parse::<i64>().ok().filter(|value| *value > 0)
}

impl MessageQuery {
    pub(super) fn validate(&self) -> Result<MessagePage, AdminError> {
        self.scope.validate()?;
        if self.limit.is_some_and(|limit| !(1..=100).contains(&limit))
            || self.id.is_some_and(|id| id <= 0)
            || self
                .subject
                .as_ref()
                .is_some_and(|subject| subject.len() > 128 || subject.chars().any(char::is_control))
            || self.state.as_deref().is_some_and(|state| {
                !matches!(
                    state,
                    "available"
                        | "leased"
                        | "completed"
                        | "dead_lettered"
                        | "ready"
                        | "delayed"
                        | "scheduled"
                        | "retry_delayed"
                        | "expired_lease"
                        | "ttl_due"
                        | "attempts_exhausted"
                )
            })
            || self.from_ms.is_some_and(|ms| ms < 0)
            || self.to_ms.is_some_and(|ms| ms < 0)
            || self
                .from_ms
                .zip(self.to_ms)
                .is_some_and(|(from, to)| from > to)
        {
            return Err(AdminError::Invalid("Invalid message filters or page size."));
        }
        let invalid = || AdminError::Invalid("Invalid message cursor.");
        if self.sort.is_some() {
            if self.scope.kind.as_deref() == Some("topic")
                || self.state.as_deref() != Some("dead_lettered")
            {
                return Err(AdminError::Invalid(
                    "Dead-letter ordering requires dead-lettered deliveries.",
                ));
            }
            let before = self.before.as_deref().map(|cursor| {
                let (time, id) = cursor.strip_prefix("d:")?.split_once(':')?;
                Some((
                    time.parse::<i64>().ok().filter(|value| *value >= 0)?,
                    positive_number(id)?,
                ))
            });
            Ok(MessagePage::DeadLettered {
                before: before.map(|key| key.ok_or_else(invalid)).transpose()?,
            })
        } else if self.state.as_deref() == Some("scheduled") {
            let after = self.before.as_deref().map(|cursor| {
                let (time, id) = cursor.strip_prefix("s:")?.split_once(':')?;
                Some((positive_number(time)?, positive_number(id)?))
            });
            Ok(MessagePage::Scheduled {
                after: match after {
                    Some(key) => Some(key.ok_or_else(invalid)?),
                    None => None,
                },
            })
        } else {
            let before = match self.before.as_deref() {
                Some(cursor) => positive_number(cursor).ok_or_else(invalid)?,
                None => i64::MAX,
            };
            Ok(MessagePage::Newest { before })
        }
    }
}

fn push<T: Into<rusqlite::types::Value>>(
    values: &mut Vec<rusqlite::types::Value>,
    value: T,
) -> usize {
    values.push(value.into());
    values.len()
}

const _: () = assert!(crate::broker::retry::MAX_ATTEMPTS == 5);
const EFFECTIVE: &str = "CASE
 WHEN d.state IN ('available','leased') AND d.message_expires_at_unix_ms<=?1 THEN 'ttl_due'
 WHEN d.state='leased' AND d.lease_expires_at_unix_ms<=?1 THEN 'expired_lease'
 WHEN d.state='available' AND d.attempt_count>=5 THEN 'attempts_exhausted'
 WHEN d.state='available' AND d.available_at_unix_ms>?1 AND d.attempt_count=0
      AND d.available_at_unix_ms=m.scheduled_at_unix_ms THEN 'scheduled'
 WHEN d.state='available' AND d.available_at_unix_ms>?1 THEN 'delayed'
 WHEN d.state='available' AND d.attempt_count<5 THEN 'ready'
 ELSE d.state END";

pub(super) fn messages(
    db: &mut Connection,
    query: MessageQuery,
    page: MessagePage,
    allowed_namespaces: Option<String>,
) -> rusqlite::Result<Value> {
    let topics = query.scope.kind.as_deref() == Some("topic");
    let now = now_ms();
    let mut values = vec![now.into()];
    let (select, source, table, row_id) = if topics {
        (
            "m.id, m.subject, m.content_type, m.accepted_at_unix_ms, m.expires_at_unix_ms,
          length(m.payload), m.namespace, NULL, NULL, NULL, NULL, m.target_name, NULL, NULL,
          (SELECT count(*) FROM deliveries WHERE message_id=m.id), NULL, NULL, NULL, NULL",
            "messages m",
            "m",
            "m.id",
        )
    } else {
        ("m.id, m.subject, m.content_type, m.accepted_at_unix_ms, m.expires_at_unix_ms,
          length(m.payload), m.namespace, d.id, d.attempt_count, d.state, d.lease_expires_at_unix_ms,
          d.target_name, d.subscription_name, d.dead_letter_reason, NULL,
          d.available_at_unix_ms,d.dead_lettered_at_unix_ms,r.message_id,r.delivery_id",
        "deliveries d JOIN messages m ON m.id=d.message_id
          LEFT JOIN admin_redrives r ON r.source_delivery=d.id", "d", "d.id")
    };
    let display = if topics { "'published'" } else { EFFECTIVE };
    let mut sql =
        format!("SELECT {select}, {display}, m.scheduled_at_unix_ms FROM {source} WHERE ?1>=0");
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
            sql.push_str(" AND m.scheduled_at_unix_ms>?1");
            if let Some((time, id)) = after {
                let time = push(&mut values, time);
                let id = push(&mut values, id);
                sql.push_str(&format!(
                    " AND (m.scheduled_at_unix_ms,{row_id})>(?{time},?{id})"
                ));
            }
        }
    }
    const VISIBLE_DELIVERY: &str = "d.state<>'dead_lettered' OR NOT EXISTS (
        SELECT 1 FROM admin_redrives r WHERE r.source_delivery=d.id AND r.removed_at_ms IS NOT NULL
    )";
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
            "delayed" => format!("({EFFECTIVE}) IN ('scheduled','delayed')"),
            "retry_delayed" => format!("({EFFECTIVE})='delayed'"),
            _ => format!("({EFFECTIVE})=?{}", push(&mut values, state)),
        };
        if topics {
            sql.push_str(&format!(" AND EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id=m.id AND ({matches_state}) AND ({VISIBLE_DELIVERY}))"));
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
    let limit = query.limit.unwrap_or(50);
    let order = match page {
        MessagePage::DeadLettered { .. } => "d.dead_lettered_at_unix_ms DESC, d.id DESC".to_owned(),
        MessagePage::Newest { .. } => format!("{row_id} DESC"),
        MessagePage::Scheduled { .. } => format!("m.scheduled_at_unix_ms ASC, {row_id} ASC"),
    };
    sql.push_str(&format!(
        " ORDER BY {order} LIMIT ?{}",
        push(&mut values, (limit + 1) as i64)
    ));
    let mut statement = db.prepare(&sql)?;
    let mut items = statement.query_map(rusqlite::params_from_iter(values), |row| {
        let message = row.get::<_,i64>(0)?;
        let delivery = row.get::<_,Option<i64>>(7)?;
        let schedule: Option<i64> = row.get(20)?;
        let id = delivery.unwrap_or(message);
        let cursor = match page {
            MessagePage::DeadLettered { .. } => format!("d:{}:{id}", row.get::<_, i64>(16)?),
            MessagePage::Newest { .. } => id.to_string(),
            MessagePage::Scheduled { .. } => format!("s:{}:{id}", row.get::<_, i64>(20)?),
        };
        Ok((cursor,json!({
            "messageId":message.to_string(), "subject":row.get::<_,String>(1)?,
            "contentType":row.get::<_,String>(2)?, "acceptedAtMs":row.get::<_,i64>(3)?,
            "expiresAtMs":row.get::<_,Option<i64>>(4)?, "bytes":row.get::<_,i64>(5)?,
            "namespace":row.get::<_,String>(6)?, "deliveryId":delivery.map(|id|id.to_string()),
            "attempt":row.get::<_,Option<i64>>(8)?, "state":row.get::<_,Option<String>>(9)?,
            "leaseExpiresAtMs":row.get::<_,Option<i64>>(10)?, "target":row.get::<_,String>(11)?,
            "subscription":row.get::<_,Option<String>>(12)?, "reason":row.get::<_,Option<String>>(13)?,
            "deliveryCount":row.get::<_,Option<i64>>(14)?,
            "availableAtMs":row.get::<_,Option<i64>>(15)?,
            "deadLetteredAtMs":row.get::<_,Option<i64>>(16)?,
            "redriveMessageId":row.get::<_,Option<i64>>(17)?.map(|id| id.to_string()),
            "redriveDeliveryId":row.get::<_,Option<i64>>(18)?.map(|id| id.to_string()),
            "status":row.get::<_,String>(19)?, "scheduledAtMs":schedule
        })))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if items.len() > limit {
        items.pop();
        items.last().map(|(cursor, _)| cursor.clone())
    } else {
        None
    };
    Ok(
        json!({"items":items.into_iter().map(|(_,value)|value).collect::<Vec<_>>(),"nextBefore":next,"sampledAtMs":now}),
    )
}

pub(super) fn message(
    db: &mut Connection,
    id: i64,
    payload: bool,
    before: i64,
    allowed_namespaces: Option<String>,
) -> rusqlite::Result<Option<Value>> {
    let tx = db.transaction()?;
    let sql = if payload {
        "SELECT namespace, subject, content_type, headers_json, accepted_at_unix_ms, expires_at_unix_ms,
          ttl_ms, correlation_id, deduplication_key, payload, scheduled_at_unix_ms FROM messages WHERE id=?1
          AND (?2 IS NULL OR namespace IN (SELECT value FROM json_each(?2)))"
    } else {
        "SELECT namespace, subject, content_type, headers_json, accepted_at_unix_ms, expires_at_unix_ms,
          ttl_ms, correlation_id, deduplication_key, NULL, scheduled_at_unix_ms FROM messages WHERE id=?1
          AND (?2 IS NULL OR namespace IN (SELECT value FROM json_each(?2)))"
    };
    let detail = tx.query_row(sql, params![id, allowed_namespaces], |row| {
        let encoded = row.get::<_, Option<Vec<u8>>>(9)?.map(|bytes| STANDARD.encode(bytes));
        let headers: Value = serde_json::from_str(&row.get::<_,String>(3)?)
            .map_err(|error| rusqlite::Error::FromSqlConversionFailure(3,rusqlite::types::Type::Text,Box::new(error)))?;
        Ok(json!({"messageId":id.to_string(),"namespace":row.get::<_,String>(0)?,
            "subject":row.get::<_,String>(1)?,"contentType":row.get::<_,String>(2)?,"headers":headers,
            "acceptedAtMs":row.get::<_,i64>(4)?,"expiresAtMs":row.get::<_,Option<i64>>(5)?,
            "ttlMs":row.get::<_,Option<i64>>(6)?,"correlationId":row.get::<_,Option<String>>(7)?,
            "deduplicationKey":row.get::<_,Option<String>>(8)?,"payloadBase64":encoded,
            "scheduledAtMs":row.get::<_,Option<i64>>(10)?}))
    }).optional()?;
    let Some(mut detail) = detail else {
        return Ok(None);
    };
    {
        let mut statement = tx.prepare(&format!(
            "SELECT d.id,d.target_kind,d.target_name,d.subscription_name,d.state,d.attempt_count,
            d.available_at_unix_ms,d.lease_expires_at_unix_ms,d.completed_at_unix_ms,d.dead_letter_reason,
            d.dead_lettered_at_unix_ms,d.lease_owner_application,r.removed_at_ms,({EFFECTIVE})
            FROM deliveries d JOIN messages m ON m.id=d.message_id
            LEFT JOIN admin_redrives r ON r.source_delivery=d.id
            WHERE d.message_id=?2 AND d.id<?3 ORDER BY d.id DESC LIMIT 101",
        ))?;
        let mut items = statement.query_map(params![now_ms(),id,before], |row| {
            Ok(json!({"id":row.get::<_,i64>(0)?.to_string(),"kind":row.get::<_,String>(1)?,
                "target":row.get::<_,String>(2)?,"subscription":row.get::<_,Option<String>>(3)?,
                "state":row.get::<_,String>(4)?,"attempt":row.get::<_,i64>(5)?,
                "availableAtMs":row.get::<_,i64>(6)?,"leaseExpiresAtMs":row.get::<_,Option<i64>>(7)?,
                "completedAtMs":row.get::<_,Option<i64>>(8)?,"reason":row.get::<_,Option<String>>(9)?,
                "deadLetteredAtMs":row.get::<_,Option<i64>>(10)?,"leaseOwner":row.get::<_,Option<String>>(11)?,
                "removedAtMs":row.get::<_,Option<i64>>(12)?,"status":row.get::<_,String>(13)?}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if items.len() == 101 {
            items.pop();
            items.last().map(|row| row["id"].clone())
        } else {
            None
        };
        detail["deliveries"] = json!(items);
        detail["nextBefore"] = json!(next);
    }
    tx.commit()?;
    Ok(Some(detail))
}

pub(super) fn counts(db: &Connection, scope: &Scope) -> rusqlite::Result<Value> {
    let now = now_ms();
    let mut values = vec![now.into()];
    let conditions = scope.conditions("d", &mut values);
    db.query_row(&format!("SELECT count(*) FILTER (WHERE d.state='available'),
      count(*) FILTER (WHERE d.state='leased'),count(*) FILTER (WHERE d.state='completed'),
      count(*) FILTER (WHERE d.state='dead_lettered' AND NOT EXISTS (
        SELECT 1 FROM admin_redrives r WHERE r.source_delivery=d.id AND r.removed_at_ms IS NOT NULL
      )),
      min(m.accepted_at_unix_ms) FILTER (WHERE d.state IN ('available','leased')),
      count(*) FILTER (WHERE ({EFFECTIVE})='ready'),count(*) FILTER (WHERE ({EFFECTIVE})='delayed'),
      count(*) FILTER (WHERE ({EFFECTIVE})='expired_lease'),count(*) FILTER (WHERE ({EFFECTIVE})='ttl_due'),
      count(*) FILTER (WHERE ({EFFECTIVE})='scheduled'),
      min(d.available_at_unix_ms) FILTER (WHERE ({EFFECTIVE})='scheduled'),
      min(d.available_at_unix_ms) FILTER (WHERE ({EFFECTIVE})='ready')
      FROM deliveries d JOIN messages m ON m.id=d.message_id WHERE ?1>=0{conditions}"),
      rusqlite::params_from_iter(values), |row| {
        let available: i64 = row.get(0)?;
        let leased: i64 = row.get(1)?;
        let retry_delayed: i64 = row.get(6)?;
        let scheduled: i64 = row.get(9)?;
        Ok(json!({"pending":available+leased,"available":available,"leased":leased,
          "completed":row.get::<_,i64>(2)?,"deadLettered":row.get::<_,i64>(3)?,
          "oldestMs":row.get::<_,Option<i64>>(4)?.map(|time|now.saturating_sub(time).max(0)),
          "oldestReadyAgeMs":row.get::<_,Option<i64>>(11)?.map(|time|now.saturating_sub(time).max(0)),
          "ready":row.get::<_,i64>(5)?,"delayed":retry_delayed+scheduled,
          "scheduled":scheduled,"retryDelayed":retry_delayed,"nextScheduledAtMs":row.get::<_,Option<i64>>(10)?,
          "expiredLeases":row.get::<_,i64>(7)?,"ttlDue":row.get::<_,i64>(8)?}))
      })
}
