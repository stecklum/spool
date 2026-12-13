use super::audit::make_audit;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::delivery::DeliveryTarget;
use crate::broker::message::EntityName;
use crate::broker::scope::valid_name;
use crate::broker::store::administration::{Resource, ResourceKind};
use crate::broker::store::inspect;
use crate::broker::store::inspect::catalog::CatalogQuery;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;

pub(super) fn routes() -> Router<Console> {
    Router::new().route(
        "/resources",
        get(resources)
            .post(create_resource)
            .put(update_resource)
            .delete(remove_resource),
    )
}

async fn resources(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<CatalogQuery>,
) -> Result<Json<inspect::catalog::CatalogPage>, AdminError> {
    let (_, _, grants) = state.identify(&headers, false, true)?;
    if query.namespace.as_deref().is_some_and(|ns| !valid_name(ns))
        || query
            .topic
            .as_deref()
            .is_some_and(|topic| !valid_name(topic))
        || query
            .after
            .as_ref()
            .is_some_and(|cursor| cursor.len() > 195 || !cursor.split('/').all(valid_name))
    {
        return Err(AdminError::Invalid("Invalid resource filter or cursor."));
    }
    if let Some(namespace) = &query.namespace {
        grants.require(Role::Viewer, Some(namespace))?;
    }
    let allowed = grants.allowed_namespaces(Role::Viewer)?;
    let page = state.shared.reader.catalog(query, allowed).await?;
    Ok(Json(page))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceInput {
    kind: ResourceKind,
    namespace: String,
    name: String,
    topic: Option<String>,
    #[serde(default)]
    filters: Vec<String>,
}

fn parse_resource(input: ResourceInput) -> Result<(Resource, Vec<String>, String), AdminError> {
    let namespace = input
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let name = input
        .name
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid resource name."))?;
    let topic = input
        .topic
        .as_deref()
        .map(str::parse)
        .transpose()
        .map_err(|_| AdminError::Invalid("Invalid topic."))?;
    if (input.kind == ResourceKind::Subscription) != topic.is_some()
        || input.kind == ResourceKind::Namespace && input.namespace != input.name
        || input.kind != ResourceKind::Subscription && !input.filters.is_empty()
    {
        return Err(AdminError::Invalid("Invalid resource fields."));
    }
    let label = format!(
        "{}/{}/{}/{}",
        input.namespace,
        input.kind.label(),
        input.topic.as_deref().unwrap_or(""),
        input.name
    );
    Ok((
        Resource {
            kind: input.kind,
            namespace,
            name,
            topic,
        },
        input.filters,
        label,
    ))
}

async fn create_resource(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<ResourceInput>,
) -> Result<StatusCode, AdminError> {
    write_resource(state, headers, input, false).await
}

async fn update_resource(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<ResourceInput>,
) -> Result<StatusCode, AdminError> {
    if input.kind != ResourceKind::Subscription {
        return Err(AdminError::Invalid(
            "Only subscription filters can be updated.",
        ));
    }
    write_resource(state, headers, input, true).await
}

async fn write_resource(
    state: Console,
    headers: HeaderMap,
    input: ResourceInput,
    replace: bool,
) -> Result<StatusCode, AdminError> {
    let (resource, filters, label) = parse_resource(input)?;
    let namespace =
        (resource.kind != ResourceKind::Namespace).then_some(resource.namespace.as_str());
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, namespace, true, true)?;
    let audit = make_audit(
        &actor,
        if replace {
            "resource.update"
        } else {
            "resource.create"
        },
        label,
    );
    state
        .shared
        .store
        .with_access_guard(access_guard)
        .write_resource(resource, filters, replace, audit)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn remove_resource(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<ResourceInput>,
) -> Result<StatusCode, AdminError> {
    let (resource, _, label) = parse_resource(input)?;
    let namespace =
        (resource.kind != ResourceKind::Namespace).then_some(resource.namespace.as_str());
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, namespace, true, true)?;
    state
        .shared
        .config
        .delete(
            resource,
            make_audit(&actor, "resource.delete", label),
            state.shared.target.clone(),
            access_guard,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeliveryStateQuery {
    kind: ResourceKind,
    namespace: String,
    name: String,
    topic: Option<String>,
}

impl DeliveryStateQuery {
    pub(super) fn parse(self) -> Result<(EntityName, DeliveryTarget), AdminError> {
        let (resource, _, _) = parse_resource(ResourceInput {
            kind: self.kind,
            namespace: self.namespace,
            name: self.name,
            topic: self.topic,
            filters: Vec::new(),
        })?;
        let target = match (resource.kind, resource.topic) {
            (ResourceKind::Queue, None) => DeliveryTarget::Queue(resource.name),
            (ResourceKind::Subscription, Some(topic)) => DeliveryTarget::Subscription {
                topic,
                subscription: resource.name,
            },
            _ => return Err(AdminError::Invalid("Choose a queue or subscription.")),
        };
        Ok((resource.namespace, target))
    }
}
