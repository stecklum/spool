use super::audit::make_audit;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::store::StoreError;
use crate::broker::store::retention::{
    PruneOptions, PruneResult, RetentionPage, RetentionPolicy, RetentionUpdate,
};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/retention", post(prune))
        .route("/retention/automatic", get(list_retention))
        .route(
            "/retention/automatic/{namespace}",
            axum::routing::put(configure_retention),
        )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionQuery {
    #[serde(default)]
    after: String,
}

async fn list_retention(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<RetentionQuery>,
) -> Result<Json<RetentionPage>, AdminError> {
    let (_, _, grants) = state.identify(&headers, false, false)?;
    let allowed = grants.allowed_namespaces(Role::Operator)?;
    Ok(Json(
        state.shared.reader.retention(query.after, allowed).await?,
    ))
}

async fn configure_retention(
    State(state): State<Console>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
    Json(input): Json<RetentionUpdate>,
) -> Result<Json<RetentionPolicy>, AdminError> {
    let (identity, guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(&name), true, true)?;
    let namespace = name
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    state
        .shared
        .store
        .with_access_guard(guard)
        .configure_retention(namespace, input, identity.label())
        .await
        .map(Json)
        .map_err(|error| match error {
            StoreError::AdminConflict => AdminError::Conflict(
                "This policy changed. Close and reopen it to review the latest settings.",
            ),
            StoreError::InvalidPrune => {
                AdminError::Invalid("Choose at least seven days and a valid policy revision.")
            }
            error => error.into(),
        })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Prune {
    namespace: String,
    completed_before_unix_ms: i64,
    after_message_id: String,
    scan_limit: usize,
    dry_run: bool,
    preview_token: Option<String>,
}

async fn prune(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Prune>,
) -> Result<Json<PruneResult>, AdminError> {
    let role = if input.dry_run {
        Role::Operator
    } else {
        Role::Admin
    };
    let (actor, access_guard) =
        state.authorize_namespace(&headers, role, Some(&input.namespace), true, true)?;
    let namespace = input
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let missing_preview = !input.dry_run && input.preview_token.is_none();
    let options = PruneOptions {
        completed_before_unix_ms: input.completed_before_unix_ms,
        after_message_id: input
            .after_message_id
            .parse()
            .map_err(|_| AdminError::Invalid("Invalid message ID."))?,
        scan_limit: input.scan_limit,
        dry_run: input.dry_run,
        preview_token: input.preview_token,
    };
    let audit = make_audit(
        &actor,
        if input.dry_run {
            "retention.preview"
        } else {
            "retention.apply"
        },
        input.namespace,
    );
    let result = state
        .shared
        .store
        .with_access_guard(access_guard)
        .prune_audited(namespace, options, audit)
        .await
        .map_err(|error| match error {
            StoreError::AdminConflict => {
                AdminError::Conflict("The deletion set changed. Run a new preview.")
            }
            StoreError::InvalidPrune if missing_preview => {
                AdminError::Invalid("Run a preview before applying retention.")
            }
            error => error.into(),
        })?;
    Ok(Json(result))
}
