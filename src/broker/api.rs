mod authentication;
mod dto;
pub(super) mod error;
#[cfg(unix)]
pub(super) mod target;

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) use tests::crash_tests::run_publish_crash;

use std::{sync::Arc, time::Duration};

use axum::{
    Extension, Json, Router,
    extract::{
        DefaultBodyLimit, FromRequest, FromRequestParts, MatchedPath, Path, Query, Request, State,
    },
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{AUTHORIZATION, CACHE_CONTROL},
        request::Parts,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use opentelemetry::global;
use opentelemetry_http::HeaderExtractor;
use serde::de::DeserializeOwned;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::config::ApiToken;

use self::{authentication::authenticate, dto::*, error::ApiError};
use super::{
    configuration::Active,
    delivery::LeaseSettlement,
    health::Health,
    message::{EntityName, NewMessage, PublishTarget},
    metrics::{self, BrokerMetrics},
    operations::Statistics,
    resource::{EntityKey, SubscriptionDefinition, SubscriptionKey},
    security::{
        ApiKeyId, Principal,
        authorization::{AuthorizationPolicy, ConsumerAccess},
        oauth2::OAuth2Verifier,
        rate_limit::RateLimits,
    },
    store::actor::MessageStoreHandle,
};

const BODY_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_SLOTS: usize = 64;
const BODY_LIMIT: usize = 512 * 1024;
const CONSUMER_SLOTS: usize = 8;
const AUTHENTICATION_SLOTS: usize = 16;
use super::metrics::RECEIVE_HTTP_ROUTE;
const SLOW_REQUEST_THRESHOLD: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct ReceivedDeliveries(usize);

#[derive(Clone)]
struct BrokerApiState {
    store: MessageStoreHandle,
    authorization: Arc<AuthorizationPolicy>,
    consumer_slots: Arc<Semaphore>,
    authentication_slots: Arc<Semaphore>,
    request_slots: Arc<Semaphore>,
    limits: Arc<RateLimits>,
    body_timeout: BodyTimeout,
    shutdown: CancellationToken,
    health: Health,
    statistics: Statistics,
    active: Option<watch::Receiver<Arc<Active>>>,
    amqp_instance: Option<uuid::Uuid>,
}

impl BrokerApiState {
    fn new(
        store: MessageStoreHandle,
        shutdown: CancellationToken,
        authorization: AuthorizationPolicy,
    ) -> Self {
        let limits = Arc::new(RateLimits::new(&authorization));
        Self {
            store,
            authorization: Arc::new(authorization),
            limits,
            request_slots: Arc::new(Semaphore::new(REQUEST_SLOTS)),
            body_timeout: BodyTimeout(BODY_TIMEOUT),
            consumer_slots: Arc::new(Semaphore::new(CONSUMER_SLOTS)),
            authentication_slots: Arc::new(Semaphore::new(AUTHENTICATION_SLOTS)),
            shutdown,
            health: Health::default(),
            statistics: Statistics::default(),
            active: None,
            amqp_instance: None,
        }
    }

    fn consumer_permit(&self) -> Result<OwnedSemaphorePermit, ApiError> {
        Arc::clone(&self.consumer_slots)
            .try_acquire_owned()
            .map_err(|_| ApiError::ConsumerCapacityExhausted)
    }
}

#[derive(Clone)]
struct RequestPolicy {
    token: ApiToken,
    store: MessageStoreHandle,
    authentication_slots: Arc<Semaphore>,
    request_slots: Arc<Semaphore>,
    limits: Arc<RateLimits>,
    body_timeout: BodyTimeout,
    shutdown: CancellationToken,
    oauth2: Option<Arc<OAuth2Verifier>>,
    active: Option<watch::Receiver<Arc<Active>>>,
    authorization: Arc<AuthorizationPolicy>,
}

pub(super) fn router(
    store: MessageStoreHandle,
    token: ApiToken,
    shutdown: CancellationToken,
    oauth2: Option<Arc<OAuth2Verifier>>,
    authorization: AuthorizationPolicy,
    health: Health,
    statistics: Statistics,
) -> Router {
    let mut state = BrokerApiState::new(store, shutdown, authorization);
    state.health = health;
    state.statistics = statistics;
    router_with_state(state, token, oauth2)
}

pub(super) fn with_managed_access(
    store: MessageStoreHandle,
    token: ApiToken,
    shutdown: CancellationToken,
    health: Health,
    statistics: Statistics,
    active: watch::Receiver<Arc<Active>>,
) -> Router {
    let mut state = BrokerApiState::new(store, shutdown, AuthorizationPolicy::default());
    state.health = health;
    state.statistics = statistics;
    state.active = Some(active);
    router_with_state(state, token, None)
}

#[derive(Clone)]
struct RequestAccess {
    authorization: Arc<AuthorizationPolicy>,
    limits: Arc<RateLimits>,
    access_guard: Option<super::store::AccessGuard>,
}

fn router_with_state(
    state: BrokerApiState,
    token: ApiToken,
    oauth2: Option<Arc<OAuth2Verifier>>,
) -> Router {
    let policy = RequestPolicy {
        token,
        store: state.store.clone(),
        authentication_slots: state.authentication_slots.clone(),
        request_slots: state.request_slots.clone(),
        limits: state.limits.clone(),
        body_timeout: state.body_timeout,
        shutdown: state.shutdown.clone(),
        oauth2,
        active: state.active.clone(),
        authorization: state.authorization.clone(),
    };
    let administrative = Router::new()
        .route("/operations/statistics", get(statistics))
        .route("/namespaces/{namespace}/maintenance/prune", post(prune))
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
        .route(
            "/namespaces/{namespace}/dead-letters/query",
            post(list_dead_letters),
        )
        .route(
            "/namespaces/{namespace}/api-keys",
            post(create_api_key).get(list_api_keys),
        )
        .route(
            "/namespaces/{namespace}/api-keys/{key_id}/revoke",
            post(revoke_api_key),
        )
        .route_layer(middleware::from_fn(protect_administration));
    let protected = administrative
        .merge(operational_routes())
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(policy, protect_request));

    Router::new()
        .route("/livez", get(|| async { "ok" }))
        .route("/readyz", get(readiness))
        .nest("/v1", protected)
        .layer(middleware::from_fn_with_state(
            BrokerMetrics::new(&metrics::meter()),
            observe_http,
        ))
        .with_state(state)
}

fn operational_routes() -> Router<BrokerApiState> {
    Router::new()
        .route("/namespaces/{namespace}/publish", post(publish))
        .route("/namespaces/{namespace}/receive", post(receive))
        .route(
            "/namespaces/{namespace}/deliveries/{id}/complete",
            post(complete),
        )
        .route(
            "/namespaces/{namespace}/deliveries/complete-batch",
            post(complete_batch),
        )
        .route("/namespaces/{namespace}/deliveries/{id}/renew", post(renew))
        .route(
            "/namespaces/{namespace}/deliveries/{id}/abandon",
            post(abandon),
        )
        .route(
            "/namespaces/{namespace}/deliveries/{id}/dead-letter",
            post(dead_letter),
        )
}

async fn prune(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<PruneRequest>,
) -> Result<Json<super::store::retention::PruneResult>, ApiError> {
    let dry_run = request.dry_run;
    let result = state
        .store
        .prune(parse_namespace(&namespace)?, request.try_into()?)
        .await
        .map_err(|error| match error {
            super::store::StoreError::AdminConflict => ApiError::RetentionPreviewConflict,
            error => error.into(),
        })?;
    if !dry_run {
        tracing::info!("broker retention batch committed");
    }
    Ok(Json(result))
}

async fn statistics(State(state): State<BrokerApiState>) -> Json<serde_json::Value> {
    Json(state.statistics.response())
}

async fn readiness(State(state): State<BrokerApiState>) -> impl IntoResponse {
    let status = if state.health.ready(&state.shutdown) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, [(CACHE_CONTROL, "no-store")])
}

async fn observe_http(
    State(metrics): State<BrokerMetrics>,
    request: Request,
    next: Next,
) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_owned();
    let context = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    if route == RECEIVE_HTTP_ROUTE {
        let started = std::time::Instant::now();
        let response = next.run(request).await;
        let status = response.status();
        let elapsed = started.elapsed();

        // A receive can spend most of its lifetime waiting for work. Record its
        // outcome separately from the storage spans and end-to-end HTTP metric.
        let count = response
            .extensions()
            .get::<ReceivedDeliveries>()
            .map_or(0, |count| count.0);
        metrics.receive_result(if status != StatusCode::OK {
            "failed"
        } else if count > 0 {
            "delivered"
        } else {
            "empty"
        });
        if status != StatusCode::OK || count > 0 {
            let span = tracing::info_span!(
                "spool.broker.receive.result",
                http.route = route.as_str(),
                http.response.status_code = status.as_u16(),
                deliveries = count as i64,
                request.duration_ms = elapsed.as_secs_f64() * 1_000.0,
                otel.status_code = tracing::field::Empty,
            );
            let _ = span.set_parent(context);
            if status.is_client_error() || status.is_server_error() {
                span.record("otel.status_code", "ERROR");
            }
        }
        metrics.http(route, status.as_u16(), elapsed);
        return response;
    }
    let span = tracing::info_span!(
        "spool.broker.http_request",
        otel.kind = "server",
        http.route = route.as_str(),
        http.response.status_code = tracing::field::Empty,
        namespace = tracing::field::Empty,
        auth_method = tracing::field::Empty,
        application = tracing::field::Empty,
        credential_id = tracing::field::Empty,
    );
    let _ = span.set_parent(context);

    async move {
        let started = std::time::Instant::now();
        let response = next.run(request).await;
        let status = response.status().as_u16();
        let elapsed = started.elapsed();
        tracing::Span::current().record("http.response.status_code", status);
        if route.starts_with("/v1/")
            && !matches!(status, 401 | 403)
            && elapsed >= SLOW_REQUEST_THRESHOLD
        {
            tracing::warn!(
                http.route = route.as_str(),
                http.response.status_code = status,
                duration_ms = elapsed.as_secs_f64() * 1_000.0,
                "Slow broker HTTP request"
            );
        }
        metrics.http(route, status, elapsed);
        response
    }
    .instrument(span)
    .await
}

async fn protect_request(
    State(policy): State<RequestPolicy>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = process_request(&policy, request, next)
        .await
        .into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn require_bootstrap(principal: &Principal) -> Result<(), ApiError> {
    match principal {
        Principal::Bootstrap => Ok(()),
        Principal::ApiKey(_) | Principal::OAuth2(_) => Err(ApiError::Forbidden),
    }
}

async fn process_request(
    policy: &RequestPolicy,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let active = policy
        .active
        .as_ref()
        .map(|settings| settings.borrow().clone());
    let access = match &active {
        Some(active) => RequestAccess {
            authorization: active.authorization.clone(),
            limits: active.limits.clone(),
            access_guard: None,
        },
        None => RequestAccess {
            authorization: policy.authorization.clone(),
            limits: policy.limits.clone(),
            access_guard: None,
        },
    };
    access.limits.global()?;
    let _permit = Arc::clone(&policy.request_slots)
        .try_acquire_owned()
        .map_err(|_| ApiError::RequestCapacityExhausted)?;
    let principal = authenticate(
        policy,
        request.headers(),
        active.as_ref().map(|settings| &settings.oauth2),
    )
    .await?;
    let span = tracing::Span::current();
    match &principal {
        Principal::Bootstrap => {
            span.record("auth_method", "bootstrap");
        }
        Principal::ApiKey(identity) => {
            span.record("auth_method", "api_key");
            span.record("application", identity.application.as_str());
            span.record("credential_id", identity.key_id.to_wire_string());
        }
        Principal::OAuth2(identity) => {
            span.record("auth_method", "oauth2");
            span.record("application", identity.application.as_str());
        }
    }
    if let Some(identity) = principal.application_identity() {
        access.limits.application(&identity)?;
    }
    if policy.shutdown.is_cancelled() {
        return Err(ApiError::ShuttingDown);
    }
    request.headers_mut().remove(AUTHORIZATION);
    request.extensions_mut().insert(principal);
    request.extensions_mut().insert(access);
    request.extensions_mut().insert(policy.body_timeout);
    Ok(next.run(request).await)
}

#[derive(Clone, Copy)]
struct BodyTimeout(Duration);

async fn protect_administration(
    Extension(principal): Extension<Principal>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    require_bootstrap(&principal)?;
    Ok(next.run(request).await)
}

struct ApiJson<T>(T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for ApiJson<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let timeout = request
            .extensions()
            .get::<BodyTimeout>()
            .map_or(BODY_TIMEOUT, |value| value.0);
        let Json(value) = tokio::time::timeout(timeout, Json::<T>::from_request(request, state))
            .await
            .map_err(|_| ApiError::RequestBodyTimeout)??;
        Ok(Self(value))
    }
}

struct ApiPath<T>(T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for ApiPath<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Path(value) = Path::<T>::from_request_parts(parts, state)
            .await
            .map_err(|_| ApiError::InvalidRequest)?;
        Ok(Self(value))
    }
}

struct ApiQuery<T>(T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for ApiQuery<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Query(value) = Query::<T>::from_request_parts(parts, state)
            .await
            .map_err(|_| ApiError::InvalidRequest)?;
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
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<PublishRequest>,
) -> Result<(StatusCode, Json<PublishResponse>), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let message = NewMessage::try_from(request)?;
    request_access
        .authorization
        .authorize_publish(&principal, &namespace, message.target())?;
    let outcome = state
        .store
        .with_access_guard(request_access.access_guard)
        .publish(namespace, message)
        .await?;
    let (status, response) = PublishResponse::from_outcome(outcome)?;
    Ok((status, Json(response)))
}

const AMQP_INSTANCE_HEADER: &str = "spool-amqp-instance";

fn check_amqp_instance(
    state: &BrokerApiState,
    headers: &HeaderMap,
    required: bool,
) -> Result<(), ApiError> {
    let Some(value) = headers.get(AMQP_INSTANCE_HEADER) else {
        return if required {
            Err(ApiError::InvalidRequest)
        } else {
            Ok(())
        };
    };
    let expected = value
        .to_str()
        .ok()
        .and_then(|value| uuid::Uuid::parse_str(value).ok());
    if expected.is_none() || expected != state.amqp_instance {
        return Err(ApiError::AmqpInstanceMismatch);
    }
    Ok(())
}

async fn amqp_capabilities(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    ApiPath(namespace): ApiPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let identity = principal
        .application_identity()
        .ok_or(ApiError::Forbidden)?;
    if identity.namespace() != &parse_namespace(&namespace)? {
        return Err(ApiError::Forbidden);
    }
    let instance = state.amqp_instance.ok_or(ApiError::TargetNotFound)?;
    Ok((
        [(CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "version": 1,
            "instance": instance.to_string(),
            "namespace": namespace,
            "application": identity.application().as_str(),
        })),
    ))
}

async fn amqp_publish_receipt(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath((namespace, id)): ApiPath<(String, String)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    check_amqp_instance(&state, &headers, true)?;
    let namespace = parse_namespace(&namespace)?;
    let identity = principal
        .application_identity()
        .ok_or(ApiError::Forbidden)?;
    if identity.namespace() != &namespace {
        return Err(ApiError::Forbidden);
    }
    let id = uuid::Uuid::parse_str(&id).map_err(|_| ApiError::InvalidRequest)?;
    let (target, outcome) = state
        .store
        .with_access_guard(request_access.access_guard)
        .read_publish_receipt(identity, id)
        .await?
        .ok_or(ApiError::TargetNotFound)?;
    request_access
        .authorization
        .authorize_publish(&principal, &namespace, &target)?;
    let (_, response) = PublishResponse::from_outcome(outcome)?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(response)))
}

async fn receive(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<ReceiveRequest>,
) -> Result<Response, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let access = request_access
        .authorization
        .consumer_access(&principal, &namespace)?;
    let (target, limit, wait) = request.into_parameters()?;
    access.authorize(&namespace, &target)?;
    let _application_permit = match &access {
        ConsumerAccess::Trusted => None,
        ConsumerAccess::Application { identity, .. } => Some(
            request_access
                .limits
                .consumer_slots(identity)
                .ok_or(ApiError::Internal)?
                .clone()
                .try_acquire_owned()
                .map_err(|_| ApiError::ConsumerCapacityExhausted)?,
        ),
    };
    let _permit = state.consumer_permit()?;
    let deliveries = match request_access.access_guard {
        Some(guard) => {
            state
                .store
                .receive_wait_guarded(access, namespace, target, limit, wait, guard)
                .await?
        }
        None => {
            state
                .store
                .receive_wait(access, namespace, target, limit, wait)
                .await?
        }
    }
    .into_iter()
    .map(LeasedDeliveryDto::try_from)
    .collect::<Result<Vec<_>, _>>()?;
    let count = ReceivedDeliveries(deliveries.len());
    Ok((Extension(count), Json(ReceiveResponse { deliveries })).into_response())
}

fn authorize_settlement(
    authorization: &AuthorizationPolicy,
    principal: &Principal,
    (namespace, id): (String, String),
    request: SettlementRequest,
) -> Result<(ConsumerAccess, LeaseSettlement), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let access = authorization.consumer_access(principal, &namespace)?;
    let settlement = request.into_settlement(namespace, &id)?;
    Ok((access, settlement))
}

async fn complete(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(path): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<StatusCode, ApiError> {
    let (access, settlement) =
        authorize_settlement(&request_access.authorization, &principal, path, request)?;
    state
        .store
        .with_access_guard(request_access.access_guard)
        .complete(access, settlement)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn complete_batch(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<CompleteBatchRequest>,
) -> Result<Json<CompleteBatchResponse>, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let access = request_access
        .authorization
        .consumer_access(&principal, &namespace)?;
    let settlements = request.into_settlements(&namespace)?;
    let results = state
        .store
        .with_access_guard(request_access.access_guard)
        .complete_batch(access, namespace, settlements)
        .await?;
    Ok(Json(CompleteBatchResponse {
        results: results.into_iter().map(Into::into).collect(),
    }))
}

async fn renew(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(path): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<Json<LeaseDto>, ApiError> {
    let (access, settlement) =
        authorize_settlement(&request_access.authorization, &principal, path, request)?;
    Ok(Json(
        state
            .store
            .with_access_guard(request_access.access_guard)
            .renew(access, settlement)
            .await?
            .try_into()?,
    ))
}

async fn abandon(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(path): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<StatusCode, ApiError> {
    let (access, settlement) =
        authorize_settlement(&request_access.authorization, &principal, path, request)?;
    state
        .store
        .with_access_guard(request_access.access_guard)
        .abandon(access, settlement)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn dead_letter(
    State(state): State<BrokerApiState>,
    Extension(principal): Extension<Principal>,
    Extension(request_access): Extension<RequestAccess>,
    ApiPath(path): ApiPath<(String, String)>,
    ApiJson(request): ApiJson<SettlementRequest>,
) -> Result<StatusCode, ApiError> {
    let (access, settlement) =
        authorize_settlement(&request_access.authorization, &principal, path, request)?;
    state
        .store
        .with_access_guard(request_access.access_guard)
        .dead_letter(access, settlement)
        .await?;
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

async fn create_api_key(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(request): ApiJson<CreateApiKeyRequest>,
) -> Result<(StatusCode, Json<IssuedApiKeyDto>), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let issued = state
        .store
        .create_api_key(namespace, request.application.parse()?)
        .await?;
    Ok((StatusCode::CREATED, Json(issued.try_into()?)))
}

async fn list_api_keys(
    State(state): State<BrokerApiState>,
    ApiPath(namespace): ApiPath<String>,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> Result<Json<ApiKeyPageResponse>, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let (after, limit) = query.into_api_key_parameters()?;
    let page = state.store.list_api_keys(namespace, after, limit).await?;
    Ok(Json(page.try_into()?))
}

async fn revoke_api_key(
    State(state): State<BrokerApiState>,
    ApiPath((namespace, key_id)): ApiPath<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let namespace = parse_namespace(&namespace)?;
    let id = ApiKeyId::try_from_wire(&key_id).map_err(|_| ApiError::InvalidRequest)?;
    state.store.revoke_api_key(namespace, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
