mod dto;
mod error;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, FromRequest, FromRequestParts, MatchedPath, Path, Query, Request, State,
    },
    http::{HeaderValue, StatusCode, header::CACHE_CONTROL, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use opentelemetry::global;
use opentelemetry_http::HeaderExtractor;
use serde::de::DeserializeOwned;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{auth::is_authorized, config::ApiToken};

use self::{dto::*, error::ApiError};
use super::{
    message::{EntityName, PublishTarget},
    resource::{EntityKey, SubscriptionDefinition, SubscriptionKey},
    store::actor::MessageStoreHandle,
};

const BODY_LIMIT: usize = 512 * 1024;
const CONSUMER_SLOTS: usize = 8;

#[derive(Clone)]
struct BrokerApiState {
    store: MessageStoreHandle,
    consumer_slots: Arc<Semaphore>,
    shutdown: CancellationToken,
}

impl BrokerApiState {
    fn new(store: MessageStoreHandle, shutdown: CancellationToken) -> Self {
        Self {
            store,
            consumer_slots: Arc::new(Semaphore::new(CONSUMER_SLOTS)),
            shutdown,
        }
    }

    fn consumer_permit(&self) -> Result<OwnedSemaphorePermit, ApiError> {
        Arc::clone(&self.consumer_slots)
            .try_acquire_owned()
            .map_err(|_| ApiError::capacity_exhausted())
    }
}

#[derive(Clone)]
struct RequestPolicy {
    token: ApiToken,
    shutdown: CancellationToken,
}

pub(super) fn router(
    store: MessageStoreHandle,
    token: ApiToken,
    shutdown: CancellationToken,
) -> Router {
    router_with_state(BrokerApiState::new(store, shutdown), token)
}

fn router_with_state(state: BrokerApiState, token: ApiToken) -> Router {
    let policy = RequestPolicy {
        token,
        shutdown: state.shutdown.clone(),
    };
    let protected = Router::new()
        .route("/namespaces", post(create_namespace).get(list_namespaces))
        .route("/namespaces/{namespace}", get(get_namespace))
        .route(
            "/namespaces/{namespace}/queues",
            post(create_queue).get(list_queues),
        )
        .route(
            "/namespaces/{namespace}/topics",
            post(create_topic).get(list_topics),
        )
        .route(
            "/namespaces/{namespace}/topics/{topic}/subscriptions",
            post(create_subscription).get(list_subscriptions),
        )
        .route("/namespaces/{namespace}/publish", post(publish))
        .route("/namespaces/{namespace}/receive", post(receive))
        .route(
            "/namespaces/{namespace}/deliveries/{id}/complete",
            post(complete),
        )
        .route("/namespaces/{namespace}/deliveries/{id}/renew", post(renew))
        .route(
            "/namespaces/{namespace}/deliveries/{id}/abandon",
            post(abandon),
        )
        .route(
            "/namespaces/{namespace}/dead-letters/query",
            post(list_dead_letters),
        )
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(policy, protect_request));

    Router::new()
        .route("/livez", get(|| async { "ok" }))
        .nest("/v1", protected)
        .with_state(state)
}

async fn protect_request(
    State(policy): State<RequestPolicy>,
    request: Request,
    next: Next,
) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("/v1", MatchedPath::as_str);
    let span = tracing::info_span!(
        "spool.broker.http_request",
        otel.kind = "server",
        http.route = route,
        namespace = tracing::field::Empty,
    );
    let context = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    let _ = span.set_parent(context);

    async move {
        let mut response = if !is_authorized(request.headers(), &policy.token) {
            ApiError::unauthorized().into_response()
        } else if policy.shutdown.is_cancelled() {
            ApiError::shutting_down().into_response()
        } else {
            next.run(request).await
        };
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }
    .instrument(span)
    .await
}

struct ApiJson<T>(T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for ApiJson<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let Json(value) = Json::<T>::from_request(request, state).await?;
        Ok(Self(value))
    }
}

struct ApiPath<T>(T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for ApiPath<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Path(value) = Path::<T>::from_request_parts(parts, state)
            .await
            .map_err(|_| ApiError::invalid_request())?;
        Ok(Self(value))
    }
}

struct ApiQuery<T>(T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for ApiQuery<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Query(value) = Query::<T>::from_request_parts(parts, state)
            .await
            .map_err(|_| ApiError::invalid_request())?;
        Ok(Self(value))
    }
}

fn parse_namespace(value: &str) -> Result<EntityName, ApiError> {
    let namespace: EntityName = value.parse()?;
    tracing::Span::current().record("namespace", namespace.as_str());
    Ok(namespace)
}

async fn create_namespace(
    State(state): State<BrokerApiState>,
    ApiJson(request): ApiJson<NameDto>,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    state
        .store
        .create_namespace(parse_namespace(&request.name)?)
        .await?;
    Ok((StatusCode::CREATED, Json(request)))
}

async fn get_namespace(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
) -> Result<Json<NameDto>, ApiError> {
    let namespace = state
        .store
        .get_namespace(parse_namespace(&namespace)?)
        .await?;
    Ok(Json(namespace.into()))
}

async fn list_namespaces(
    State(state): State<BrokerApiState>,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> Result<Json<NamePageResponse>, ApiError> {
    let (after, limit) = query.into_parameters()?;
    Ok(Json(
        state.store.list_namespaces(after, limit).await?.into(),
    ))
}

async fn list_queues(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> Result<Json<NamePageResponse>, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (after, limit) = query.into_parameters()?;
    Ok(Json(
        state
            .store
            .list_queues(namespace, after, limit)
            .await?
            .into(),
    ))
}

async fn list_topics(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> Result<Json<NamePageResponse>, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (after, limit) = query.into_parameters()?;
    Ok(Json(
        state
            .store
            .list_topics(namespace, after, limit)
            .await?
            .into(),
    ))
}

async fn create_queue(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<NameDto>,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    create_resource(
        &state,
        parse_namespace(&namespace)?,
        PublishTarget::Queue(request.name.parse()?),
        request,
    )
    .await
}

async fn create_topic(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<NameDto>,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    create_resource(
        &state,
        parse_namespace(&namespace)?,
        PublishTarget::Topic(request.name.parse()?),
        request,
    )
    .await
}

async fn create_resource(
    state: &BrokerApiState,
    namespace: EntityName,
    target: PublishTarget,
    request: NameDto,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    state
        .store
        .create_entity(EntityKey::new(namespace, target))
        .await?;
    Ok((StatusCode::CREATED, Json(request)))
}

async fn create_subscription(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, topic)): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SubscriptionDto>,
) -> Result<(StatusCode, Json<SubscriptionDto>), ApiError> {
    let key = SubscriptionKey::new(
        parse_namespace(&namespace)?,
        topic.parse()?,
        request.name.parse()?,
    );
    let subscription = SubscriptionDefinition::try_new(key, request.filters)?;
    let response = SubscriptionDto::from(&subscription);
    state.store.create_subscription(subscription).await?;
    Ok((StatusCode::CREATED, Json(response)))
}

async fn list_subscriptions(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, topic)): ApiPath<(String, String)>,
) -> Result<Json<SubscriptionsResponse>, ApiError> {
    let subscriptions = state
        .store
        .list_subscriptions(parse_namespace(&namespace)?, topic.parse()?)
        .await?;
    Ok(Json(SubscriptionsResponse {
        subscriptions: subscriptions.iter().map(Into::into).collect(),
    }))
}

async fn publish(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<PublishRequest>,
) -> Result<(StatusCode, Json<PublishResponse>), ApiError> {
    let outcome = state
        .store
        .publish(parse_namespace(&namespace)?, request.try_into()?)
        .await?;
    let (status, response) = PublishResponse::from_outcome(outcome)?;
    Ok((status, Json(response)))
}

async fn receive(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<ReceiveRequest>,
) -> Result<Response, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (target, limit, wait) = request.into_parameters()?;
    let _permit = state.consumer_permit()?;
    let deliveries = state
        .store
        .receive_wait(namespace, target, limit, wait)
        .await?
        .into_iter()
        .map(LeasedDeliveryDto::try_from)
        .collect::<Result<_, _>>()?;
    Ok(Json(ReceiveResponse { deliveries }).into_response())
}

async fn complete(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, id)): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<StatusCode, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (id, token) = request.into_parameters(&id)?;
    state.store.complete(namespace, id, token).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn renew(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, id)): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<Json<LeaseDto>, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (id, token) = request.into_parameters(&id)?;
    Ok(Json(
        state.store.renew(namespace, id, token).await?.try_into()?,
    ))
}

async fn abandon(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, id)): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<StatusCode, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (id, token) = request.into_parameters(&id)?;
    state.store.abandon(namespace, id, token).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_dead_letters(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<DeadLetterRequest>,
) -> Result<Response, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (target, limit) = request.into_parameters()?;
    let _permit = state.consumer_permit()?;
    let dead_letters = state
        .store
        .list_dead_letters(namespace, target, limit)
        .await?
        .into_iter()
        .map(DeadLetterDto::try_from)
        .collect::<Result<_, _>>()?;
    Ok(Json(DeadLetterResponse { dead_letters }).into_response())
}
