use std::time::{Duration, SystemTime};

use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::broker::{
    message::{EntityName, PublishTarget},
    publish::{PublishOutcome, PublishReceipt},
    security::authorization::ApplicationIdentity,
};

use super::{
    SqliteMessageStore, StoreError, message_id_from_sql, message_id_to_sql, system_time_to_unix_ms,
    unix_ms_to_system_time,
};

const RETENTION: Duration = Duration::from_secs(300);

pub(super) fn save(
    connection: &Connection,
    identity: &ApplicationIdentity,
    target: &PublishTarget,
    id: Uuid,
    outcome: &PublishOutcome,
) -> Result<(), StoreError> {
    let now = SystemTime::now();
    connection
        .execute(
            "DELETE FROM amqp_publish_receipts WHERE id IN (
                SELECT id FROM amqp_publish_receipts WHERE expires_at_unix_ms <= ?1
                ORDER BY expires_at_unix_ms LIMIT 32
             )",
            [system_time_to_unix_ms(now)?],
        )
        .map_err(StoreError::Publish)?;
    let (created, receipt) = match outcome {
        PublishOutcome::Created(value) => (true, value),
        PublishOutcome::Existing(value) => (false, value),
    };
    connection
        .execute(
            "INSERT INTO amqp_publish_receipts
             (id, namespace, application, target_kind, target_name, message_id,
              accepted_at_unix_ms, delivery_count, created, expires_at_unix_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                id.to_string(),
                identity.namespace().as_str(),
                identity.application().as_str(),
                target.kind(),
                target.entity_name(),
                message_id_to_sql(receipt.message_id())?,
                system_time_to_unix_ms(receipt.accepted_at())?,
                i64::try_from(receipt.delivery_count()).map_err(|_| {
                    StoreError::invalid_stored_data("amqp_publish_receipts.delivery_count", None)
                })?,
                created,
                system_time_to_unix_ms(now + RETENTION)?,
            ],
        )
        .map_err(StoreError::Publish)?;
    Ok(())
}

impl SqliteMessageStore {
    pub(in crate::broker) fn read_amqp_publish_receipt(
        &self,
        identity: &ApplicationIdentity,
        id: Uuid,
    ) -> Result<Option<(PublishTarget, PublishOutcome)>, StoreError> {
        let row: Option<(String, String, i64, i64, i64, bool)> = self
            .connection
            .query_row(
                "SELECT target_kind, target_name, message_id, accepted_at_unix_ms,
                        delivery_count, created
                 FROM amqp_publish_receipts
                 WHERE id = ?1 AND namespace = ?2 AND application = ?3 AND expires_at_unix_ms > ?4",
                params![
                    id.to_string(),
                    identity.namespace().as_str(),
                    identity.application().as_str(),
                    system_time_to_unix_ms(SystemTime::now())?,
                ],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(StoreError::Read)?;
        let Some((kind, name, message_id, accepted, count, created)) = row else {
            return Ok(None);
        };
        let name = name.parse::<EntityName>().map_err(|error| {
            StoreError::invalid_stored_data("amqp_publish_receipts.target_name", Some(error))
        })?;
        let target = match kind.as_str() {
            "queue" => PublishTarget::Queue(name),
            "topic" => PublishTarget::Topic(name),
            _ => {
                return Err(StoreError::invalid_stored_data(
                    "amqp_publish_receipts.target_kind",
                    None,
                ));
            }
        };
        let receipt = PublishReceipt::new(
            message_id_from_sql(message_id).map_err(|error| {
                StoreError::invalid_stored_data("amqp_publish_receipts.message_id", Some(error))
            })?,
            unix_ms_to_system_time(accepted)?,
            usize::try_from(count).map_err(|_| {
                StoreError::invalid_stored_data("amqp_publish_receipts.delivery_count", None)
            })?,
        );
        let outcome = if created {
            PublishOutcome::Created(receipt)
        } else {
            PublishOutcome::Existing(receipt)
        };
        Ok(Some((target, outcome)))
    }
}
