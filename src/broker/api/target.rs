use std::time::{SystemTime, UNIX_EPOCH};

use crate::broker::{
    access::{Access, DataConfig, ManagementPermission, OAuthProfile, Snapshot},
    delivery::DeliveryTarget,
    retry::PolicyUpdate,
    security::{
        ApiKey, ApiKeyId, OAuth2Identity,
        oauth2::{AccessTokenVerifier, OAuth2Error, VerifiedAccessToken},
    },
    store::retry_policy::PolicyView,
    store::{
        AccessGuard, StoreError,
        administration::{Audit, Resource, ResourceKind},
        delivery_pause::{DeliveryState, DeliveryStateInput},
        history::Lookup,
        retention::{RetentionPolicy, RetentionUpdate},
    },
};

use super::*;

#[derive(Clone)]
pub(in crate::broker) struct DataAccess {
    access: Access,
    verifier: Option<Arc<AccessTokenVerifier>>,
    keys_enabled: bool,
}

pub(in crate::broker) struct DataIdentity {
    pub principal: Principal,
    pub expires_at: SystemTime,
    key_id: Option<ApiKeyId>,
}

impl DataAccess {
    pub(in crate::broker) fn new(access: Access, config: &DataConfig) -> Result<Self, OAuth2Error> {
        Ok(Self {
            access,
            verifier: config.oauth2.as_ref().map(verifier).transpose()?,
            keys_enabled: config.api_keys.enabled,
        })
    }

    pub(in crate::broker) fn guard(
        &self,
        snapshot: Arc<Snapshot>,
        identity: &DataIdentity,
    ) -> AccessGuard {
        AccessGuard::new(
            self.access.subscribe(),
            snapshot,
            identity.key_id,
            Some(identity.expires_at),
        )
    }

    pub(in crate::broker) async fn authenticate(
        &self,
        store: &MessageStoreHandle,
        snapshot: &Snapshot,
        wire: &str,
    ) -> Result<DataIdentity, ApiError> {
        let (principal, key_id, expiry) = if wire.starts_with("spool_k") && self.keys_enabled {
            let key = ApiKey::try_from_wire(wire).map_err(|_| ApiError::Unauthorized)?;
            let identity = store
                .authenticate_api_key(key.id(), key.digest())
                .await?
                .ok_or(ApiError::Unauthorized)?;
            let expiry = identity
                .expires_at
                .filter(|expires| *expires > SystemTime::now())
                .ok_or(ApiError::Unauthorized)?;
            let key_id = identity.key_id;
            let span = tracing::Span::current();
            span.record("auth_method", "api_key");
            span.record("credential_id", key_id.to_wire_string());
            (Principal::ApiKey(identity), Some(key_id), expiry)
        } else {
            let verifier = self.verifier.as_ref().ok_or(ApiError::Unauthorized)?;
            let token = verify_jwt(verifier, wire).await?;
            if snapshot.key_is_blocked(&token.issuer, &token.key_id) {
                return Err(ApiError::InvalidAccessToken);
            }
            let (namespace, application) = snapshot
                .data_identity(&token.issuer, &token.subject, &token.client_id)
                .ok_or(ApiError::Forbidden)?;
            let expires_at = token_expiry(token.expires_at_unix_secs)?;
            tracing::Span::current().record("auth_method", "oauth2");
            (
                Principal::OAuth2(OAuth2Identity {
                    issuer: token.issuer,
                    subject: token.subject,
                    client_id: token.client_id,
                    namespace: namespace.clone(),
                    application: application.clone(),
                }),
                None,
                expires_at,
            )
        };
        Ok(DataIdentity {
            principal,
            expires_at: expiry,
            key_id,
        })
    }
}

#[derive(Clone)]
struct ManagementAccess {
    access: Access,
    verifier: Arc<AccessTokenVerifier>,
    limits: Arc<RateLimits>,
}

#[derive(Clone)]
struct ManagementCaller {
    snapshot: Arc<Snapshot>,
    token: VerifiedAccessToken,
    guard: AccessGuard,
}

impl ManagementCaller {
    fn require(
        &self,
        namespace: &EntityName,
        permission: ManagementPermission,
    ) -> Result<(), ApiError> {
        self.snapshot
            .management_allowed(
                &self.token.issuer,
                &self.token.subject,
                &self.token.client_id,
                namespace,
                permission,
            )
            .then_some(())
            .ok_or(ApiError::Forbidden)
    }

    fn actor(&self) -> String {
        format!(
            "oauth2:{} · {} · {}",
            self.token.issuer, self.token.subject, self.token.client_id
        )
    }

    fn audit(&self, action: &'static str, target: String) -> Audit {
        Audit {
            actor: self.actor(),
            action,
            target,
        }
    }
}

fn verifier(profile: &OAuthProfile) -> Result<Arc<AccessTokenVerifier>, OAuth2Error> {
    AccessTokenVerifier::new(
        profile.issuer.clone(),
        profile.audience.clone(),
        profile.jwks_url.clone(),
        profile.max_token_ttl,
    )
    .map(Arc::new)
}

pub(in crate::broker) fn data(
    store: MessageStoreHandle,
    data: DataAccess,
    health: Health,
    shutdown: CancellationToken,
) -> Router {
    let access = data.access.clone();
    let mut state = BrokerApiState::new(store, shutdown, AuthorizationPolicy::default());
    state.health = health;
    state.amqp_instance = access.amqp_instance();
    let protected = operational_routes()
        .route(
            "/namespaces/{namespace}/amqp-capabilities",
            get(amqp_capabilities),
        )
        .route(
            "/namespaces/{namespace}/publish-receipts/{id}",
            get(amqp_publish_receipt),
        )
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(
            (state.clone(), data),
            protect_data,
        ));
    Router::new()
        .route("/livez", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(readiness).layer(middleware::from_fn_with_state(access, require_policy)),
        )
        .nest("/v1", protected)
        .layer(middleware::from_fn_with_state(
            BrokerMetrics::new(&metrics::meter()),
            observe_http,
        ))
        .with_state(state)
}

pub(in crate::broker) fn management(
    store: MessageStoreHandle,
    access: Access,
    profile: &OAuthProfile,
    health: Health,
    shutdown: CancellationToken,
) -> Result<Router, OAuth2Error> {
    let mut state = BrokerApiState::new(store, shutdown, AuthorizationPolicy::default());
    state.health = health;
    let protected = Router::new()
        .route(
            "/namespaces/{namespace}/queues",
            get(management_list_queues).post(management_create_queue),
        )
        .route(
            "/namespaces/{namespace}/topics",
            get(management_list_topics).post(management_create_topic),
        )
        .route(
            "/namespaces/{namespace}/topics/{topic}/subscriptions",
            get(management_list_subscriptions).post(management_create_subscription),
        )
        .route(
            "/namespaces/{namespace}/messages/{id}/history",
            get(message_history),
        )
        .route(
            "/namespaces/{namespace}/deliveries/{id}/history",
            get(delivery_history),
        )
        .route(
            "/namespaces/{namespace}/retention",
            get(retention_policy).put(configure_retention),
        )
        .route(
            "/namespaces/{namespace}/queues/{queue}/retry-policy",
            get(get_retry).put(set_retry).delete(reset_retry),
        )
        .route(
            "/namespaces/{namespace}/topics/{topic}/subscriptions/{subscription}/retry-policy",
            get(get_retry).put(set_retry).delete(reset_retry),
        )
        .route(
            "/namespaces/{namespace}/queues/{queue}/delivery-state",
            get(queue_delivery_state).put(set_queue_delivery_state),
        )
        .route(
            "/namespaces/{namespace}/topics/{topic}/subscriptions/{subscription}/delivery-state",
            get(subscription_delivery_state).put(set_subscription_delivery_state),
        )
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(
            (
                state.clone(),
                ManagementAccess {
                    access: access.clone(),
                    verifier: verifier(profile)?,
                    limits: Arc::new(RateLimits::new(&AuthorizationPolicy::default())),
                },
            ),
            protect_management,
        ));
    Ok(Router::new()
        .route("/livez", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(readiness).layer(middleware::from_fn_with_state(access, require_policy)),
        )
        .nest("/v1", protected)
        .layer(middleware::from_fn_with_state(
            BrokerMetrics::new(&metrics::meter()),
            observe_http,
        ))
        .with_state(state))
}

async fn require_policy(State(access): State<Access>, request: Request, next: Next) -> Response {
    if access.snapshot().revision == 0 {
        return no_store(ApiError::BrokerUnavailable.into_response());
    }
    next.run(request).await
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn access_token(request: &Request) -> Result<&str, ApiError> {
    authentication::bearer_token(request.headers())
        .filter(|value| value.len() <= 16 * 1024)
        .ok_or(ApiError::Unauthorized)
}

fn token_expiry(seconds: u64) -> Result<SystemTime, ApiError> {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .ok_or(ApiError::InvalidAccessToken)
}

fn snapshot(access: &Access) -> Result<Arc<Snapshot>, ApiError> {
    let snapshot = access.snapshot();
    if snapshot.revision == 0 {
        return Err(ApiError::BrokerUnavailable);
    }
    Ok(snapshot)
}

async fn verify_jwt(
    verifier: &AccessTokenVerifier,
    wire: &str,
) -> Result<VerifiedAccessToken, ApiError> {
    if wire.splitn(4, '.').count() != 3 {
        return Err(ApiError::Unauthorized);
    }
    verifier
        .authenticate(wire)
        .await
        .map_err(|error| match error {
            OAuth2Error::InvalidToken => ApiError::InvalidAccessToken,
            OAuth2Error::UnmappedIdentity => ApiError::Forbidden,
            OAuth2Error::KeysUnavailable => ApiError::IdentityProviderUnavailable,
        })
}

async fn protect_data(
    State((state, data)): State<(BrokerApiState, DataAccess)>,
    request: Request,
    next: Next,
) -> Response {
    no_store(
        data_request(&state, &data, request, next)
            .await
            .into_response(),
    )
}

async fn data_request(
    state: &BrokerApiState,
    data: &DataAccess,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let snapshot = snapshot(&data.access)?;
    snapshot.limits.global()?;
    let _request_permit = state
        .request_slots
        .try_acquire()
        .map_err(|_| ApiError::RequestCapacityExhausted)?;
    let wire = access_token(&request)?;
    let verification = state
        .authentication_slots
        .try_acquire()
        .map_err(|_| ApiError::AuthenticationCapacityExhausted)?;
    let authenticated = data.authenticate(&state.store, &snapshot, wire).await?;
    let principal = &authenticated.principal;
    drop(verification);

    let identity = principal
        .application_identity()
        .ok_or(ApiError::Forbidden)?;
    tracing::Span::current().record("application", identity.application().as_str());
    snapshot.limits.application(&identity)?;
    if state.shutdown.is_cancelled() {
        return Err(ApiError::ShuttingDown);
    }
    if data.access.snapshot().revision != snapshot.revision {
        return Err(ApiError::AccessChanged);
    }

    check_amqp_instance(state, request.headers(), false)?;
    request.headers_mut().remove(AUTHORIZATION);
    let guard = data.guard(snapshot.clone(), &authenticated);
    request.extensions_mut().insert(authenticated.principal);
    request.extensions_mut().insert(state.body_timeout);
    request.extensions_mut().insert(RequestAccess {
        authorization: snapshot.authorization.clone(),
        limits: snapshot.limits.clone(),
        access_guard: Some(guard),
    });
    Ok(next.run(request).await)
}

async fn protect_management(
    State((state, management)): State<(BrokerApiState, ManagementAccess)>,
    request: Request,
    next: Next,
) -> Response {
    no_store(
        management_request(&state, &management, request, next)
            .await
            .into_response(),
    )
}

async fn management_request(
    state: &BrokerApiState,
    management: &ManagementAccess,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    management.limits.global()?;
    let _request_permit = state
        .request_slots
        .try_acquire()
        .map_err(|_| ApiError::RequestCapacityExhausted)?;
    let wire = access_token(&request)?;
    let verification = state
        .authentication_slots
        .try_acquire()
        .map_err(|_| ApiError::AuthenticationCapacityExhausted)?;
    let token = verify_jwt(&management.verifier, wire).await?;
    drop(verification);
    if state.shutdown.is_cancelled() {
        return Err(ApiError::ShuttingDown);
    }
    let snapshot = snapshot(&management.access)?;
    if snapshot.key_is_blocked(&token.issuer, &token.key_id) {
        return Err(ApiError::InvalidAccessToken);
    }
    tracing::Span::current().record("auth_method", "oauth2_management");
    request.headers_mut().remove(AUTHORIZATION);
    request.extensions_mut().insert(state.body_timeout);
    let expiry = token_expiry(token.expires_at_unix_secs)?;
    let guard = AccessGuard::new(
        management.access.subscribe(),
        snapshot.clone(),
        None,
        Some(expiry),
    );
    request.extensions_mut().insert(ManagementCaller {
        snapshot,
        token,
        guard,
    });
    Ok(next.run(request).await)
}

async fn management_list_queues(
    State(mut state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(namespace): ApiPath<String>,
    query: ApiQuery<PageQuery>,
) -> Result<Json<NamePageResponse>, ApiError> {
    caller.require(
        &parse_namespace(&namespace)?,
        ManagementPermission::QueueList,
    )?;
    state.store = state.store.with_access_guard(Some(caller.guard));
    list_queues(State(state), ApiPath(namespace), query).await
}

async fn management_list_topics(
    State(mut state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(namespace): ApiPath<String>,
    query: ApiQuery<PageQuery>,
) -> Result<Json<NamePageResponse>, ApiError> {
    caller.require(
        &parse_namespace(&namespace)?,
        ManagementPermission::TopicList,
    )?;
    state.store = state.store.with_access_guard(Some(caller.guard));
    list_topics(State(state), ApiPath(namespace), query).await
}

async fn management_list_subscriptions(
    State(mut state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, topic)): ApiPath<(String, String)>,
) -> Result<Json<SubscriptionsResponse>, ApiError> {
    caller.require(
        &parse_namespace(&namespace)?,
        ManagementPermission::SubscriptionList,
    )?;
    state.store = state.store.with_access_guard(Some(caller.guard));
    list_subscriptions(State(state), ApiPath((namespace, topic))).await
}

async fn management_create_queue(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(input): ApiJson<NameDto>,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    caller.require(&namespace, ManagementPermission::QueueCreate)?;
    let name = input.name.parse()?;
    let target = format!("{}/queue:{}", namespace.as_str(), input.name);
    write_resource(
        &state.store.with_access_guard(Some(caller.guard.clone())),
        Resource {
            kind: ResourceKind::Queue,
            namespace,
            name,
            topic: None,
        },
        Vec::new(),
        caller.audit("queue.create", target),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(input)))
}

async fn management_create_topic(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(namespace): ApiPath<String>,
    ApiJson(input): ApiJson<NameDto>,
) -> Result<(StatusCode, Json<NameDto>), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    caller.require(&namespace, ManagementPermission::TopicCreate)?;
    let name = input.name.parse()?;
    let target = format!("{}/topic:{}", namespace.as_str(), input.name);
    write_resource(
        &state.store.with_access_guard(Some(caller.guard.clone())),
        Resource {
            kind: ResourceKind::Topic,
            namespace,
            name,
            topic: None,
        },
        Vec::new(),
        caller.audit("topic.create", target),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(input)))
}

async fn management_create_subscription(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, topic)): ApiPath<(String, String)>,
    ApiJson(input): ApiJson<SubscriptionDto>,
) -> Result<(StatusCode, Json<SubscriptionDto>), ApiError> {
    let namespace = parse_namespace(&namespace)?;
    caller.require(&namespace, ManagementPermission::SubscriptionCreate)?;
    let topic = topic.parse::<EntityName>()?;
    let name = input.name.parse::<EntityName>()?;
    let definition = SubscriptionDefinition::try_new(
        SubscriptionKey::new(namespace.clone(), topic.clone(), name.clone()),
        input.filters,
    )?;
    let response = SubscriptionDto::from(&definition);
    let target = format!(
        "{}/subscription:{}/{}",
        namespace.as_str(),
        topic.as_str(),
        name.as_str()
    );
    write_resource(
        &state.store.with_access_guard(Some(caller.guard.clone())),
        Resource {
            kind: ResourceKind::Subscription,
            namespace,
            name,
            topic: Some(topic),
        },
        response.filters.clone(),
        caller.audit("subscription.create", target),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(response)))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryPage {
    before: Option<i64>,
}

async fn message_history(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((name, id)): ApiPath<(String, i64)>,
    ApiQuery(page): ApiQuery<HistoryPage>,
) -> Result<Json<serde_json::Value>, ApiError> {
    history(
        state,
        caller,
        name,
        Lookup::Message {
            id,
            before: page.before,
        },
    )
    .await
}

async fn delivery_history(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((name, id)): ApiPath<(String, i64)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    history(state, caller, name, Lookup::Delivery(id)).await
}

async fn history(
    state: BrokerApiState,
    caller: ManagementCaller,
    name: String,
    lookup: Lookup,
) -> Result<Json<serde_json::Value>, ApiError> {
    let namespace = parse_namespace(&name)?;
    caller.require(&namespace, ManagementPermission::HistoryRead)?;
    if !lookup.valid() {
        return Err(ApiError::InvalidRequest);
    }
    state
        .store
        .with_access_guard(Some(caller.guard))
        .history(namespace, lookup)
        .await?
        .map(Json)
        .ok_or(ApiError::HistoryNotFound)
}

async fn retention_policy(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(name): ApiPath<String>,
) -> Result<Json<RetentionPolicy>, ApiError> {
    let namespace = parse_namespace(&name)?;
    caller.require(&namespace, ManagementPermission::RetentionRead)?;
    Ok(Json(
        state
            .store
            .with_access_guard(Some(caller.guard))
            .retention_policy(namespace)
            .await?,
    ))
}

async fn configure_retention(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(name): ApiPath<String>,
    ApiJson(input): ApiJson<RetentionUpdate>,
) -> Result<Json<RetentionPolicy>, ApiError> {
    let namespace = parse_namespace(&name)?;
    caller.require(&namespace, ManagementPermission::RetentionWrite)?;
    let actor = caller.actor();
    state
        .store
        .with_access_guard(Some(caller.guard))
        .configure_retention(namespace, input, actor)
        .await
        .map(Json)
        .map_err(|error| match error {
            StoreError::AdminConflict => ApiError::RetentionConflict,
            error => error.into(),
        })
}

#[derive(serde::Deserialize)]
struct RetryPath {
    namespace: String,
    queue: Option<String>,
    topic: Option<String>,
    subscription: Option<String>,
}

impl RetryPath {
    fn parse(
        self,
        caller: &ManagementCaller,
        permission: ManagementPermission,
    ) -> Result<(EntityName, DeliveryTarget), ApiError> {
        let ns = parse_namespace(&self.namespace)?;
        caller.require(&ns, permission)?;
        let target = match (self.queue, self.topic, self.subscription) {
            (Some(q), None, None) => DeliveryTarget::Queue(q.parse()?),
            (None, Some(topic), Some(sub)) => DeliveryTarget::Subscription {
                topic: topic.parse()?,
                subscription: sub.parse()?,
            },
            _ => return Err(ApiError::InvalidRequest),
        };
        Ok((ns, target))
    }
}

async fn get_retry(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(path): ApiPath<RetryPath>,
) -> Result<Json<PolicyView>, ApiError> {
    let (ns, target) = path.parse(&caller, ManagementPermission::RetryRead)?;
    Ok(Json(
        state
            .store
            .with_access_guard(Some(caller.guard))
            .retry_policy(ns, target)
            .await?,
    ))
}

async fn set_retry(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(path): ApiPath<RetryPath>,
    ApiJson(input): ApiJson<PolicyUpdate>,
) -> Result<Json<PolicyView>, ApiError> {
    let policy = input.policy().map_err(|_| ApiError::InvalidRequest)?;
    write_retry(state, caller, path, Some(policy), input.expected_revision).await
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ResetQuery {
    expected_revision: i64,
}

async fn reset_retry(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath(path): ApiPath<RetryPath>,
    ApiQuery(query): ApiQuery<ResetQuery>,
) -> Result<Json<PolicyView>, ApiError> {
    write_retry(state, caller, path, None, query.expected_revision).await
}

async fn write_retry(
    state: BrokerApiState,
    caller: ManagementCaller,
    path: RetryPath,
    policy: Option<crate::broker::retry::RetryPolicy>,
    expected: i64,
) -> Result<Json<PolicyView>, ApiError> {
    let (ns, target) = path.parse(&caller, ManagementPermission::RetryWrite)?;
    if expected <= 0 {
        return Err(ApiError::InvalidRequest);
    }
    let actor = caller.actor();
    state
        .store
        .with_access_guard(Some(caller.guard))
        .configure_retry(ns, target, policy, expected, actor)
        .await
        .map(Json)
        .map_err(|err| match err {
            StoreError::AdminConflict => ApiError::RetryConflict,
            other => other.into(),
        })
}

async fn queue_delivery_state(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, queue)): ApiPath<(String, String)>,
) -> Result<Json<DeliveryState>, ApiError> {
    manage_delivery_state(
        state,
        caller,
        parse_namespace(&namespace)?,
        DeliveryTarget::Queue(queue.parse()?),
        None,
    )
    .await
}

async fn set_queue_delivery_state(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, queue)): ApiPath<(String, String)>,
    ApiJson(input): ApiJson<DeliveryStateInput>,
) -> Result<Json<DeliveryState>, ApiError> {
    manage_delivery_state(
        state,
        caller,
        parse_namespace(&namespace)?,
        DeliveryTarget::Queue(queue.parse()?),
        Some(input.paused),
    )
    .await
}

async fn subscription_delivery_state(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, topic, subscription)): ApiPath<(String, String, String)>,
) -> Result<Json<DeliveryState>, ApiError> {
    manage_delivery_state(
        state,
        caller,
        parse_namespace(&namespace)?,
        DeliveryTarget::Subscription {
            topic: topic.parse()?,
            subscription: subscription.parse()?,
        },
        None,
    )
    .await
}

async fn set_subscription_delivery_state(
    State(state): State<BrokerApiState>,
    Extension(caller): Extension<ManagementCaller>,
    ApiPath((namespace, topic, subscription)): ApiPath<(String, String, String)>,
    ApiJson(input): ApiJson<DeliveryStateInput>,
) -> Result<Json<DeliveryState>, ApiError> {
    manage_delivery_state(
        state,
        caller,
        parse_namespace(&namespace)?,
        DeliveryTarget::Subscription {
            topic: topic.parse()?,
            subscription: subscription.parse()?,
        },
        Some(input.paused),
    )
    .await
}

async fn manage_delivery_state(
    state: BrokerApiState,
    caller: ManagementCaller,
    namespace: EntityName,
    target: DeliveryTarget,
    paused: Option<bool>,
) -> Result<Json<DeliveryState>, ApiError> {
    use ManagementPermission::*;
    let permission = match (&target, paused) {
        (DeliveryTarget::Queue(_), None) => QueueList,
        (DeliveryTarget::Queue(_), Some(_)) => QueuePause,
        (DeliveryTarget::Subscription { .. }, None) => SubscriptionList,
        (DeliveryTarget::Subscription { .. }, Some(_)) => SubscriptionPause,
    };
    caller.require(&namespace, permission)?;
    let store = state.store.with_access_guard(Some(caller.guard.clone()));
    let result = if let Some(paused) = paused {
        store
            .set_delivery_state(namespace, target, paused, caller.actor())
            .await?
    } else {
        store.delivery_state(namespace, target).await?
    };
    Ok(Json(result))
}

async fn write_resource(
    store: &MessageStoreHandle,
    resource: Resource,
    filters: Vec<String>,
    audit: Audit,
) -> Result<(), ApiError> {
    store
        .administer(move |store| {
            store
                .resource(resource, filters, false, false, &audit)
                .map(|()| ((), true))
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    use crate::broker::{access::AccessConfig, store::actor::start_message_store};

    use super::*;

    #[tokio::test]
    async fn management_requires_namespace_and_action_specific_grants() {
        use crate::broker::security::oauth2::tests::{JWKS, claims, sign, unix_now};
        use crate::test_support::TestServer;
        use axum::{body::to_bytes, http::Method};

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("auth.toml");
        let (store, worker) = start_message_store(dir.path().join("spool.db"))
            .await
            .unwrap();
        let issuer = TestServer::start(Router::new().route("/jwks", get(|| async { JWKS }))).await;
        let now = unix_now();
        let viewer = claims("viewer", "worker", now - 1, now + 60);
        let issuer_name = viewer["iss"].as_str().unwrap();
        let profile = OAuthProfile {
            issuer: issuer_name.to_owned(),
            audience: viewer["aud"].as_str().unwrap().to_owned(),
            jwks_url: issuer.endpoint.join("/jwks").unwrap(),
            max_token_ttl: Duration::from_secs(300),
        };
        let secret_file = dir.path().join("oidc-secret");
        std::fs::write(&secret_file, "local-test-secret").unwrap();
        std::fs::write(
            &file,
            format!(
                r#"
version = 1
[data.api_keys]
enabled = true
max_ttl = "1h"
[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
[management]
bind_addr = "127.0.0.1:3001"
origin = "https://console.example"
[management.oidc]
issuer = "{issuer_name}"
client_id = "console"
client_secret_file = "{}"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "strong"
[management.oauth2]
issuer = "{issuer_name}"
jwks_url = "{issuer_name}/jwks"
audience = "{}"
max_token_ttl = "5m"
"#,
                secret_file.display(),
                profile.audience
            ),
        )
        .unwrap();
        let access = Access::start(store.clone(), Arc::new(AccessConfig::load(&file).unwrap()))
            .await
            .unwrap();
        let demo: EntityName = "demo".parse().unwrap();
        store.create_namespace(demo.clone()).await.unwrap();
        for resource in [
            PublishTarget::Queue("jobs".parse().unwrap()),
            PublishTarget::Topic("events".parse().unwrap()),
        ] {
            store
                .create_entity(EntityKey::new(demo.clone(), resource))
                .await
                .unwrap();
        }
        store
            .create_subscription(
                SubscriptionDefinition::try_new(
                    SubscriptionKey::new(demo, "events".parse().unwrap(), "audit".parse().unwrap()),
                    vec!["*".into()],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        access
            .apply(
                0,
                format!(
                    r#"
version = 1
[[management_oauth_bindings]]
issuer = "{issuer_name}"
subject = "viewer"
client_id = "worker"
namespace = "demo"
permissions = ["queue:list", "subscription:list", "retention:read", "history:read", "retry:read"]
[[management_oauth_bindings]]
issuer = "{issuer_name}"
subject = "queue-admin"
client_id = "worker"
namespace = "demo"
permissions = ["queue:pause", "retention:write", "retry:write"]
[[management_oauth_bindings]]
issuer = "{issuer_name}"
subject = "subscription-admin"
client_id = "worker"
namespace = "demo"
permissions = ["subscription:pause"]
"#
                ),
                "test".into(),
            )
            .await
            .unwrap();
        let router = management(
            store.clone(),
            access,
            &profile,
            Health::default(),
            CancellationToken::new(),
        )
        .unwrap();
        let message = NewMessage::try_new(
            PublishTarget::Queue("jobs".parse().unwrap()),
            "jobs.test".parse().unwrap(),
            "text/plain".parse().unwrap(),
            bytes::Bytes::from_static(b"private"),
            crate::broker::message::MessageMetadata::try_new(
                crate::broker::message::MessageHeaders::try_from_entries(Vec::new()).unwrap(),
                None,
                None,
            )
            .unwrap(),
        )
        .unwrap();
        store
            .publish("demo".parse().unwrap(), message)
            .await
            .unwrap();
        for (subject, namespace, resource, status) in [
            ("viewer", "demo", "messages/1/history", StatusCode::OK),
            ("viewer", "demo", "deliveries/1/history", StatusCode::OK),
            (
                "viewer",
                "demo",
                "deliveries/2/history",
                StatusCode::NOT_FOUND,
            ),
            (
                "viewer",
                "demo",
                "messages/1/history?before=0",
                StatusCode::BAD_REQUEST,
            ),
            (
                "viewer",
                "other",
                "messages/1/history",
                StatusCode::FORBIDDEN,
            ),
            (
                "queue-admin",
                "demo",
                "deliveries/1/history",
                StatusCode::FORBIDDEN,
            ),
        ] {
            let bearer = sign("key-a", &claims(subject, "worker", now - 1, now + 60));
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/v1/namespaces/{namespace}/{resource}"))
                        .header(AUTHORIZATION, format!("Bearer {bearer}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{resource}");
            if status == StatusCode::OK {
                let body: serde_json::Value =
                    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                        .unwrap();
                assert_eq!(body["deliveries"][0]["deliveryId"], "1");
                assert!(body.get("payloadBase64").is_none());
            }
        }
        let queue = "/v1/namespaces/demo/queues/jobs/delivery-state";
        let subscription = "/v1/namespaces/demo/topics/events/subscriptions/audit/delivery-state";
        for (subject, method, path, body, expected, paused) in [
            ("viewer", Method::GET, queue, "", StatusCode::OK, false),
            (
                "viewer",
                Method::PUT,
                queue,
                r#"{"paused":true}"#,
                StatusCode::FORBIDDEN,
                false,
            ),
            (
                "queue-admin",
                Method::PUT,
                queue,
                r#"{"paused":true}"#,
                StatusCode::OK,
                true,
            ),
            (
                "queue-admin",
                Method::PUT,
                subscription,
                r#"{"paused":true}"#,
                StatusCode::FORBIDDEN,
                false,
            ),
            (
                "queue-admin",
                Method::PUT,
                "/v1/namespaces/other/queues/jobs/delivery-state",
                r#"{"paused":true}"#,
                StatusCode::FORBIDDEN,
                false,
            ),
            (
                "subscription-admin",
                Method::PUT,
                subscription,
                r#"{"paused":true}"#,
                StatusCode::OK,
                true,
            ),
            (
                "viewer",
                Method::GET,
                subscription,
                "",
                StatusCode::OK,
                true,
            ),
            (
                "queue-admin",
                Method::PUT,
                queue,
                r#"{"paused":false}"#,
                StatusCode::OK,
                false,
            ),
        ] {
            let bearer = sign("key-a", &claims(subject, "worker", now - 1, now + 60));
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header(AUTHORIZATION, format!("Bearer {bearer}"))
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{subject} {path}");
            if expected == StatusCode::OK {
                let body = to_bytes(response.into_body(), 1024).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["paused"], paused);
                assert_eq!(body["pausedSinceMs"].is_number(), paused);
            }
        }
        let revision = store
            .retention_policy("demo".parse().unwrap())
            .await
            .unwrap()
            .revision;
        let update =
            serde_json::json!({"enabled":true,"retentionDays":7,"expectedRevision":revision})
                .to_string();
        let update = update.as_str();
        for (subject, method, namespace, body, expected) in [
            ("viewer", Method::GET, "demo", "", StatusCode::OK),
            ("viewer", Method::PUT, "demo", update, StatusCode::FORBIDDEN),
            (
                "queue-admin",
                Method::GET,
                "demo",
                "",
                StatusCode::FORBIDDEN,
            ),
            (
                "queue-admin",
                Method::PUT,
                "other",
                update,
                StatusCode::FORBIDDEN,
            ),
            (
                "queue-admin",
                Method::PUT,
                "demo",
                r#"{"enabled":true,"retentionDays":6,"expectedRevision":0}"#,
                StatusCode::BAD_REQUEST,
            ),
            ("queue-admin", Method::PUT, "demo", update, StatusCode::OK),
            (
                "queue-admin",
                Method::PUT,
                "demo",
                update,
                StatusCode::CONFLICT,
            ),
        ] {
            let bearer = sign("key-a", &claims(subject, "worker", now - 1, now + 60));
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/v1/namespaces/{namespace}/retention"))
                        .method(method.clone())
                        .header(AUTHORIZATION, format!("Bearer {bearer}"))
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_owned()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                expected,
                "{subject} {method} {namespace}"
            );
            if expected == StatusCode::OK {
                let body: serde_json::Value =
                    serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap())
                        .unwrap();
                assert_eq!(body["enabled"], method == Method::PUT);
                assert_eq!(body["revision"] != revision, method == Method::PUT);
            }
        }
        let lookup = async |subject: &str,
                            method: Method,
                            path: &str,
                            body: serde_json::Value,
                            status: StatusCode| {
            let bearer = sign("key-a", &claims(subject, "worker", now - 1, now + 60));
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/v1/namespaces/{path}"))
                        .method(method)
                        .header(AUTHORIZATION, format!("Bearer {bearer}"))
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{subject} {path}");
            serde_json::from_slice::<serde_json::Value>(
                &to_bytes(response.into_body(), 4096).await.unwrap(),
            )
            .unwrap()
        };
        use serde_json::{Value::Null, json};
        lookup(
            "viewer",
            Method::GET,
            "other/queues/jobs/retry-policy",
            Null,
            StatusCode::FORBIDDEN,
        )
        .await;
        for path in [
            "demo/queues/jobs/retry-policy",
            "demo/topics/events/subscriptions/audit/retry-policy",
        ] {
            let initial = lookup("viewer", Method::GET, path, Null, StatusCode::OK).await;
            assert_eq!(initial["retryScheduleMs"], json!([1000, 2000, 4000, 8000]));
            let change = json!({"initialDelayMs":30000,"multiplier":3.0,"maxDelayMs":900000,"maxAttempts":6,"expectedRevision":initial["revision"]});
            lookup(
                "viewer",
                Method::PUT,
                path,
                change.clone(),
                StatusCode::FORBIDDEN,
            )
            .await;
            let mut invalid = change.clone();
            invalid["multiplier"] = json!(1.25);
            lookup(
                "queue-admin",
                Method::PUT,
                path,
                invalid,
                StatusCode::BAD_REQUEST,
            )
            .await;
            let saved = lookup(
                "queue-admin",
                Method::PUT,
                path,
                change.clone(),
                StatusCode::OK,
            )
            .await;
            assert_eq!(saved["totalRetryDelayMs"], 2100000);
            lookup(
                "queue-admin",
                Method::PUT,
                path,
                change,
                StatusCode::CONFLICT,
            )
            .await;
            let reset = format!("{path}?expectedRevision={}", saved["revision"]);
            lookup(
                "viewer",
                Method::DELETE,
                &reset,
                Null,
                StatusCode::FORBIDDEN,
            )
            .await;
            let cleared = lookup("queue-admin", Method::DELETE, &reset, Null, StatusCode::OK).await;
            assert_eq!(cleared["source"], "default");
            assert_ne!(cleared["revision"], initial["revision"]);
        }
        drop(router);
        drop(store);
        worker.join().await.unwrap();
        issuer.shutdown().await;
    }

    #[tokio::test]
    async fn target_standalone_requires_active_policy_and_scoped_expiring_keys() {
        let directory = tempfile::tempdir().unwrap();
        let config_path = directory.path().join("auth.toml");
        std::fs::write(
            &config_path,
            r#"
version = 1

[data.api_keys]
enabled = true
max_ttl = "2160h"

[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
"#,
        )
        .unwrap();
        let config = Arc::new(AccessConfig::load(&config_path).unwrap());
        let (store, worker) = start_message_store(directory.path().join("spool.db"))
            .await
            .unwrap();
        let access = Access::start(store.clone(), config.clone()).await.unwrap();
        let router = data(
            store.clone(),
            DataAccess::new(access.clone(), &config.data).unwrap(),
            Health::default(),
            CancellationToken::new(),
        );

        let publish = "/v1/namespaces/demo/publish";
        let request = |path: &str, credential: &str| {
            Request::post(path)
                .header(AUTHORIZATION, format!("Bearer {credential}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"target":{"kind":"queue","name":"jobs"},"subject":"reports.requested","contentType":"application/octet-stream","payloadBase64":"AA=="}"#))
                .unwrap()
        };
        let root_secret = "a".repeat(64);
        assert_eq!(
            router
                .clone()
                .oneshot(request(publish, &root_secret))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        let namespace: EntityName = "demo".parse().unwrap();
        let application: EntityName = "report-api".parse().unwrap();
        store.create_namespace(namespace.clone()).await.unwrap();
        store
            .create_entity(EntityKey::new(
                namespace.clone(),
                PublishTarget::Queue("jobs".parse().unwrap()),
            ))
            .await
            .unwrap();
        access
            .apply(
                0,
                r#"
version = 1

[[applications]]
namespace = "demo"
application = "report-api"
publish = ["queue:jobs"]
"#
                .into(),
                "test:operator".into(),
            )
            .await
            .unwrap();

        let legacy = store
            .create_api_key(namespace.clone(), application.clone())
            .await
            .unwrap();
        for rejected in [root_secret, legacy.credential.to_wire_string()] {
            assert_eq!(
                router
                    .clone()
                    .oneshot(request(publish, &rejected))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let issued = store
            .issue_api_key(
                namespace,
                application,
                Duration::from_secs(60),
                Audit {
                    actor: "test:operator".into(),
                    action: "api_key.issue",
                    target: "demo/report-api".into(),
                },
            )
            .await
            .unwrap();
        let key = issued.credential.to_wire_string();
        assert_eq!(
            router
                .clone()
                .oneshot(request("/v1/namespaces", &key))
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            router
                .clone()
                .oneshot(request("/v1/namespaces/other/publish", &key))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            router
                .oneshot(request(publish, &key))
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        drop(access);
        drop(store);
        worker.join().await.unwrap();
    }
}

#[cfg(test)]
mod federated;
