use serde::Deserialize;

use super::{Scope, query_number};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct MessageQuery {
    #[serde(flatten)]
    scope: Scope,
    before: Option<String>,
    sort: Option<MessageSort>,
    #[serde(default, deserialize_with = "query_number")]
    limit: Option<usize>,
    #[serde(default, deserialize_with = "query_number")]
    id: Option<i64>,
    subject: Option<String>,
    state: Option<String>,
    #[serde(default, deserialize_with = "query_number")]
    from_ms: Option<i64>,
    #[serde(default, deserialize_with = "query_number")]
    to_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum MessageSort {
    DeadLettered,
}

/// Only validated values and a decoded keyset cursor cross the read boundary.
pub(in crate::broker) struct MessageFilter {
    pub scope: Scope,
    pub page: MessagePage,
    pub limit: usize,
    pub id: Option<i64>,
    pub subject: Option<String>,
    pub state: Option<String>,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
}

pub(in crate::broker) enum MessagePage {
    DeadLettered { before: Option<(i64, i64)> },
    Newest { before: i64 },
    Scheduled { after: Option<(i64, i64)> },
}

fn positive_number(input: &str) -> Option<i64> {
    input.parse::<i64>().ok().filter(|value| *value > 0)
}

impl MessageQuery {
    pub(in crate::broker) fn validate(self) -> Result<MessageFilter, &'static str> {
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
                        | "ordering_blocked"
                        | "paused"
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
            return Err("Invalid message filters or page size.");
        }
        Ok(MessageFilter {
            page: self.page()?,
            scope: self.scope,
            limit: self.limit.unwrap_or(50),
            id: self.id,
            subject: self.subject,
            state: self.state,
            from_ms: self.from_ms,
            to_ms: self.to_ms,
        })
    }

    fn page(&self) -> Result<MessagePage, &'static str> {
        let invalid = || "Invalid message cursor.";
        if self.sort.is_some() {
            if self.scope.kind.as_deref() == Some("topic")
                || self.state.as_deref() != Some("dead_lettered")
            {
                return Err("Dead-letter ordering requires dead-lettered deliveries.");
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
