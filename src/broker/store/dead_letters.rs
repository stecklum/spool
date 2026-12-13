use std::time::Duration;

use rusqlite::{Row, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::{DeadLetter, DeliveryTarget},
    message::EntityName,
    retry::DeadLetterReason,
};

use super::{
    SqliteMessageStore, StoreError, delivery_id_from_sql, delivery_target_params,
    get_delivery_message_on, resources::require_delivery_target, unix_ms_to_system_time,
};

const LIST_DEAD_LETTERS: &str = include_str!("scripts/list_dead_letters.sql");

impl SqliteMessageStore {
    pub(crate) fn list_dead_letters(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        let limit = i64::try_from(limit)
            .ok()
            .filter(|limit| (1..=100).contains(limit))
            .ok_or(StoreError::InvalidDeadLetterLimit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(StoreError::ReadDeadLetters)?;
        require_delivery_target(&tx, namespace, target)?;

        let (kind, name, subscription) = delivery_target_params(target);
        let rows = {
            let mut statement = tx
                .prepare(LIST_DEAD_LETTERS)
                .map_err(StoreError::ReadDeadLetters)?;
            statement
                .query_map(
                    params![namespace.as_str(), kind, name, subscription, limit],
                    DeadLetterRow::from_row,
                )
                .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
                .map_err(StoreError::ReadDeadLetters)?
        };
        let letters = rows
            .into_iter()
            .map(|row| row.reconstruct(&tx, namespace, target))
            .collect::<Result<_, _>>()?;
        tx.commit().map_err(StoreError::ReadDeadLetters)?;
        Ok(letters)
    }
}

struct DeadLetterRow {
    id: i64,
    message_id: i64,
    attempt_count: i64,
    reason: Option<String>,
    max_attempts: u8,
    dead_lettered_at_unix_ms: Option<i64>,
}

impl DeadLetterRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            message_id: row.get(1)?,
            attempt_count: row.get(2)?,
            reason: row.get(3)?,
            max_attempts: row.get(5)?,
            dead_lettered_at_unix_ms: row.get(4)?,
        })
    }

    fn reconstruct(
        self,
        tx: &Transaction<'_>,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<DeadLetter, StoreError> {
        let id = delivery_id_from_sql(self.id)?;
        let invalid_reason =
            || StoreError::invalid_stored_data("deliveries.dead_letter_reason", None);
        let invalid_time =
            || StoreError::invalid_stored_data("deliveries.dead_lettered_at_unix_ms", None);
        let reason = self
            .reason
            .as_deref()
            .and_then(|reason| reason.parse::<DeadLetterReason>().ok())
            .ok_or_else(invalid_reason)?;
        let dead_lettered_at =
            unix_ms_to_system_time(self.dead_lettered_at_unix_ms.ok_or_else(invalid_time)?)
                .map_err(|_| invalid_time())?;
        let attempt_count = u64::try_from(self.attempt_count)
            .map_err(|_| StoreError::invalid_stored_data("deliveries.attempt_count", None))?;
        let message = get_delivery_message_on(tx, namespace, target, self.message_id)?;

        match reason {
            DeadLetterReason::MaxAttemptsExceeded
                if attempt_count < u64::from(self.max_attempts) =>
            {
                return Err(StoreError::invalid_stored_data(
                    "deliveries.attempt_count",
                    None,
                ));
            }
            DeadLetterReason::TtlExpired => {
                let ttl = message.message().ttl().ok_or_else(invalid_reason)?;
                let expires_at = message
                    .accepted_at()
                    .checked_add(Duration::from_millis(ttl.as_millis()))
                    .ok_or_else(invalid_time)?;
                if dead_lettered_at < expires_at {
                    return Err(invalid_time());
                }
            }
            DeadLetterReason::ConsumerRejected if attempt_count == 0 => {
                return Err(StoreError::invalid_stored_data(
                    "deliveries.attempt_count",
                    None,
                ));
            }
            DeadLetterReason::MaxAttemptsExceeded | DeadLetterReason::ConsumerRejected => {}
        }
        Ok(DeadLetter::new(
            id,
            namespace.clone(),
            target.clone(),
            message,
            attempt_count,
            reason,
            dead_lettered_at,
        ))
    }
}
