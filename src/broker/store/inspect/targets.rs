use super::{ReadError, Reader, Scope, now_ms};
use crate::broker::store::{
    delivery_pause::DeliveryState,
    projection::{Summary, scope_counts},
};

#[derive(Clone)]
pub(in crate::broker) struct TargetSample {
    pub(in crate::broker) time_ms: i64,
    pub(in crate::broker) counts: Summary,
    pub(in crate::broker) delivery_state: Option<DeliveryState>,
}

impl Reader {
    pub(in crate::broker) async fn target(
        &self,
        scope: Scope,
    ) -> Result<Option<TargetSample>, ReadError> {
        self.read(move |db| {
            let tx = db.transaction()?;
            if !scope.exists(&tx)? {
                return Ok(None);
            }
            let time_ms = now_ms();
            let sample = TargetSample {
                time_ms,
                delivery_state: scope.delivery_state(&tx)?,
                counts: scope_counts(&tx, time_ms, &scope)?,
            };
            tx.commit()?;
            Ok(Some(sample))
        })
        .await
    }

    pub(in crate::broker) async fn targets(
        &self,
        scopes: Vec<Scope>,
    ) -> Result<Vec<(String, i64, Summary)>, ReadError> {
        self.read(move |db| {
            let tx = db.transaction()?;
            let time = now_ms();
            let mut rows = Vec::with_capacity(scopes.len());
            for scope in scopes {
                if scope.exists(&tx)? {
                    rows.push((scope.key(), time, scope_counts(&tx, time, &scope)?));
                }
            }
            tx.commit()?;
            Ok(rows)
        })
        .await
    }
}
