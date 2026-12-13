use super::session::Role;
use super::{AdminError, Console};
use crate::broker::store::administration::{RedriveOutcome, Redriven};
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/deliveries/{id}/redrive", post(redrive))
        .route("/dead-letters/redrive", post(redrive_dead_letters))
}

async fn redrive(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Result<Json<Value>, AdminError> {
    let (actor, _, grants) = state.identify(&headers, true, true)?;
    let allowed = grants.allowed_namespaces(Role::Operator)?;
    if id <= 0 {
        return Err(AdminError::Invalid("Invalid delivery identifier."));
    }
    let actor = actor.label();
    let mut outcomes = state
        .shared
        .store
        .with_access_guard(grants.access_guard)
        .redrive(vec![id], false, actor, allowed)
        .await?;
    match outcomes.pop().ok_or(AdminError::Unavailable)? {
        RedriveOutcome::Redriven(done) => Ok(Json(redrive_receipt(&done))),
        RedriveOutcome::Missing(_) => Err(AdminError::Missing),
        RedriveOutcome::NotDeadLettered(_) => {
            Err(AdminError::Conflict("The delivery is not a dead letter."))
        }
    }
}

fn redrive_receipt(done: &Redriven) -> Value {
    json!({
        "sourceDeliveryId": done.source.to_string(),
        "messageId": done.message.to_string(),
        "deliveryId": done.delivery.to_string(),
        "existing": done.existing
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RedriveBatch {
    delivery_ids: Vec<String>,
    remove_source: bool,
}

async fn redrive_dead_letters(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<RedriveBatch>,
) -> Result<Json<Value>, AdminError> {
    let (actor, _, grants) = state.identify(&headers, true, true)?;
    let allowed = grants.allowed_namespaces(Role::Operator)?;
    if !(1..=100).contains(&input.delivery_ids.len()) {
        return Err(AdminError::Invalid(
            "Select between 1 and 100 dead letters.",
        ));
    }
    let mut unique = HashSet::new();
    let mut sources = Vec::new();
    for source in input.delivery_ids {
        let id = source
            .parse::<i64>()
            .ok()
            .filter(|id| *id > 0 && source.bytes().all(|byte| byte.is_ascii_digit()))
            .ok_or(AdminError::Invalid("Invalid delivery identifier."))?;
        if !unique.insert(id) {
            return Err(AdminError::Invalid(
                "The selection contains a duplicate delivery.",
            ));
        }
        sources.push(id);
    }
    let actor = actor.label();
    let outcomes = state
        .shared
        .store
        .with_access_guard(grants.access_guard)
        .redrive(sources, input.remove_source, actor, allowed)
        .await?;
    let results = outcomes.into_iter().map(|outcome| match outcome {
        RedriveOutcome::Redriven(done) => {
            let mut receipt = redrive_receipt(&done);
            receipt["status"] = json!(if done.existing { "existing" } else { "created" });
            receipt["removed"] = json!(done.removed);
            receipt["removedNow"] = json!(done.removed_now);
            receipt
        }
        RedriveOutcome::Missing(id) => json!({"sourceDeliveryId": id.to_string(), "status": "missing", "removed": false}),
        RedriveOutcome::NotDeadLettered(id) => json!({"sourceDeliveryId": id.to_string(), "status": "not_dead_lettered", "removed": false}),
    }).collect::<Vec<_>>();
    Ok(Json(json!({"results": results})))
}
