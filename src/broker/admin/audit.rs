use super::session::{Identity, Role};
use super::{AdminError, Console};
use crate::broker::store::administration::Audit;
use crate::broker::store::inspect::administration::{AuditPage, AuditQuery};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};

pub(super) fn routes() -> Router<Console> {
    Router::new().route("/audit", get(audit_log))
}

pub(super) fn make_audit(identity: &Identity, action: &'static str, target: String) -> Audit {
    Audit {
        actor: identity.label(),
        action,
        target,
    }
}

pub(super) async fn record(
    state: &Console,
    identity: &Identity,
    action: &'static str,
    target: String,
) -> Result<(), AdminError> {
    let audit = make_audit(identity, action, target);
    state.shared.store.audit(audit).await?;
    Ok(())
}

async fn audit_log(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<AuditQuery>,
) -> Result<Json<AuditPage>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    if [&query.actor, &query.action, &query.target]
        .into_iter()
        .flatten()
        .any(|value| value.len() > 512 || value.chars().any(char::is_control))
    {
        return Err(AdminError::Invalid("Invalid audit filter."));
    }
    Ok(Json(state.shared.reader.audit_log(query).await?))
}
