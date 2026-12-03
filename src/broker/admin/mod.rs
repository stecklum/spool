pub(in crate::broker) mod configuration;
mod inspect;
mod session;
pub(crate) mod telemetry;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    io::{self, Read},
    path::PathBuf,
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Redirect, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use futures_util::stream;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    access::{Access, ConsoleRole},
    health::Health,
    operations::Statistics,
    security::ApiKeyId,
    store::{
        AccessGuard, StoreError,
        actor::MessageStoreHandle,
        administration::{Audit, RedriveOutcome, Redriven, Resource, ResourceKind},
        retention::PruneOptions,
    },
};
use crate::config::ApiToken;

use configuration::{Configuration, Document};
use inspect::{MessageQuery, Reader, Scope};
use session::{Identity, Role, Sessions, Settings};

pub(in crate::broker) use session::Settings as AdminSettings;

#[derive(Debug)]
enum AdminError {
    Unauthorized,
    Forbidden,
    Reauthenticate,
    InvalidOrigin,
    InvalidCsrf,
    Missing,
    Busy,
    Unavailable,
    Invalid(&'static str),
    Conflict(&'static str),
}

impl std::fmt::Display for AdminError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.details().2)
    }
}
impl std::error::Error for AdminError {}

impl AdminError {
    fn details(&self) -> (StatusCode, &'static str, &'static str) {
        use StatusCode as S;
        match self {
            Self::Unauthorized => (S::UNAUTHORIZED, "unauthorized", "Sign in to SPOOL."),
            Self::Forbidden => (
                S::FORBIDDEN,
                "forbidden",
                "This action requires additional permissions.",
            ),
            Self::Reauthenticate => (
                S::FORBIDDEN,
                "reauthentication_required",
                "Sign in again before making this change.",
            ),
            Self::InvalidOrigin => (
                S::FORBIDDEN,
                "invalid_origin",
                "Open the console on its configured address before making changes.",
            ),
            Self::InvalidCsrf => (
                S::FORBIDDEN,
                "invalid_csrf",
                "This request could not verify your session. Reload the page and try again.",
            ),
            Self::Missing => (
                S::NOT_FOUND,
                "not_found",
                "The requested resource no longer exists.",
            ),
            Self::Busy => (
                S::TOO_MANY_REQUESTS,
                "busy",
                "The console is busy. Try again shortly.",
            ),
            Self::Unavailable => (
                S::SERVICE_UNAVAILABLE,
                "unavailable",
                "The administrative service is temporarily unavailable.",
            ),
            Self::Invalid(message) => (S::BAD_REQUEST, "invalid_request", message),
            Self::Conflict(message) => (S::CONFLICT, "conflict", message),
        }
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();
        let mut response = (status, Json(json!({"code":code,"message":message}))).into_response();
        if matches!(self, Self::Busy) {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

impl From<StoreError> for AdminError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NamespaceNotFound
            | StoreError::TopicNotFound
            | StoreError::TargetNotFound
            | StoreError::ApiKeyNotFound => Self::Missing,
            StoreError::NamespaceAlreadyExists | StoreError::ResourceAlreadyExists => {
                Self::Conflict("The resource already exists.")
            }
            StoreError::AccessChanged | StoreError::CredentialInvalid => Self::Unauthorized,
            StoreError::AdminConflict => {
                Self::Conflict("The resource is in use, or its state changed.")
            }
            StoreError::InvalidPrune => Self::Invalid(
                "Retention requires a cutoff at least seven days old and a valid cursor and page size.",
            ),
            StoreError::Resource(_) | StoreError::Message(_) => {
                Self::Invalid("Invalid resource definition.")
            }
            _ => Self::Unavailable,
        }
    }
}

type Roles = RwLock<HashMap<(String, String), Role>>;

struct Grants {
    broker: Option<Role>,
    namespaces: Vec<(String, Role)>,
    access_guard: Option<AccessGuard>,
}

impl Grants {
    fn broker(role: Role) -> Self {
        Self {
            broker: Some(role),
            namespaces: Vec::new(),
            access_guard: None,
        }
    }

    fn highest(&self) -> Option<Role> {
        self.broker
            .into_iter()
            .chain(self.namespaces.iter().map(|(_, role)| *role))
            .max()
    }

    fn require(&self, minimum: Role, namespace: Option<&str>) -> Result<Role, AdminError> {
        self.broker
            .into_iter()
            .chain(
                self.namespaces
                    .iter()
                    .filter_map(|(name, role)| (namespace == Some(name.as_str())).then_some(*role)),
            )
            .max()
            .filter(|role| *role >= minimum)
            .ok_or(AdminError::Forbidden)
    }

    fn allowed_namespaces(&self, minimum: Role) -> Result<Option<String>, AdminError> {
        if self.broker.is_some_and(|role| role >= minimum) {
            return Ok(None);
        }
        let allowed = self
            .namespaces
            .iter()
            .filter(|(_, role)| *role >= minimum)
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        if allowed.is_empty() {
            return Err(AdminError::Forbidden);
        }
        Ok(Some(json!(allowed).to_string()))
    }
}

impl From<ConsoleRole> for Role {
    fn from(role: ConsoleRole) -> Self {
        match role {
            ConsoleRole::Viewer => Self::Viewer,
            ConsoleRole::Operator => Self::Operator,
            ConsoleRole::Admin => Self::Admin,
        }
    }
}

#[derive(Clone)]
pub(super) struct Console {
    shared: Arc<Shared>,
    recovery: bool,
    statistics: Statistics,
}

struct Shared {
    settings: Settings,
    sessions: Sessions,
    roles: Roles,
    role_updates: tokio::sync::Mutex<()>,
    store: MessageStoreHandle,
    reader: Reader,
    config: Configuration,
    bootstrap: Option<ApiToken>,
    target: Option<Access>,
    telemetry: telemetry::Telemetry,
    health: Health,
    shutdown: CancellationToken,
    requests: Arc<Semaphore>,
    streams: Arc<Semaphore>,
    deployment: Deployment,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Deployment {
    pub(super) bind_address: String,
    pub(super) database: PathBuf,
    pub(super) telemetry: String,
    pub(super) version: &'static str,
}

impl Console {
    pub(super) async fn new(
        settings: Settings,
        store: MessageStoreHandle,
        config: Configuration,
        bootstrap: ApiToken,
        health: Health,
        shutdown: CancellationToken,
        deployment: Deployment,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_access(
            settings,
            store,
            config,
            Some(bootstrap),
            None,
            health,
            shutdown,
            deployment,
        )
        .await
    }

    pub(super) async fn new_target(
        settings: Settings,
        store: MessageStoreHandle,
        config: Configuration,
        policy: Access,
        health: Health,
        shutdown: CancellationToken,
        deployment: Deployment,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_access(
            settings,
            store,
            config,
            None,
            Some(policy),
            health,
            shutdown,
            deployment,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn with_access(
        settings: Settings,
        store: MessageStoreHandle,
        config: Configuration,
        bootstrap: Option<ApiToken>,
        target: Option<Access>,
        health: Health,
        shutdown: CancellationToken,
        deployment: Deployment,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let reader = Reader::new(deployment.database.clone());
        let roles = reader
            .read(|db| {
                let mut query = db.prepare("SELECT issuer,subject,role FROM admin_roles")?;
                query
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await?
            .into_iter()
            .map(|(issuer, subject, role)| {
                (
                    (issuer, subject),
                    match role.as_str() {
                        "admin" => Role::Admin,
                        "operator" => Role::Operator,
                        _ => Role::Viewer,
                    },
                )
            })
            .collect();
        let telemetry = telemetry::Telemetry::new(&deployment.database, reader.clone());
        let sessions = Sessions::new(settings.idle, settings.absolute);
        Ok(Self {
            recovery: false,
            statistics: Statistics::default(),
            shared: Arc::new(Shared {
                settings,
                sessions,
                roles: RwLock::new(roles),
                role_updates: tokio::sync::Mutex::new(()),
                store,
                reader,
                config,
                bootstrap,
                target,
                telemetry,
                health,
                shutdown,
                requests: Arc::new(Semaphore::new(32)),
                streams: Arc::new(Semaphore::new(16)),
                deployment,
            }),
        })
    }

    pub(super) fn with_statistics(mut self, statistics: Statistics) -> Self {
        self.statistics = statistics;
        self
    }

    pub(super) fn recovery_address(&self) -> Option<std::net::SocketAddr> {
        self.shared
            .settings
            .recovery
            .as_ref()
            .map(|(address, _)| *address)
    }

    pub(super) fn for_recovery(mut self) -> Self {
        self.recovery = true;
        self
    }

    pub(super) async fn sample(self) {
        self.shared
            .telemetry
            .clone()
            .run(
                self.shared.config.active.subscribe(),
                self.shared.shutdown.clone(),
            )
            .await;
    }

    fn origin(&self) -> &reqwest::Url {
        if self.recovery {
            &self
                .shared
                .settings
                .recovery
                .as_ref()
                .expect("recovery origin")
                .1
        } else {
            &self.shared.settings.origin
        }
    }

    fn validate_origin(&self, headers: &HeaderMap) -> Result<(), AdminError> {
        let actual = headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok());
        if actual != Some(self.origin().origin().ascii_serialization().as_str()) {
            return Err(AdminError::InvalidOrigin);
        }
        Ok(())
    }

    fn grants(
        &self,
        identity: &Identity,
        policy: Option<&super::access::Snapshot>,
    ) -> Result<Grants, AdminError> {
        if identity.issuer.is_empty() && self.recovery {
            return Ok(Grants::broker(Role::Admin));
        }
        if let Some(policy) = policy {
            let grants = policy
                .console_grants(&identity.issuer, &identity.subject)
                .ok_or(AdminError::Forbidden)?;
            let mut broker = None;
            let mut namespaces = Vec::new();
            for grant in grants {
                let role = Role::from(grant.role);
                if let Some(namespace) = &grant.namespace {
                    namespaces.push((namespace.as_str().to_owned(), role));
                } else {
                    broker = Some(role);
                }
            }
            return Ok(Grants {
                broker,
                namespaces,
                access_guard: None,
            });
        }
        self.shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?
            .get(&(identity.issuer.clone(), identity.subject.clone()))
            .copied()
            .map(Grants::broker)
            .ok_or(AdminError::Forbidden)
    }

    fn authorize(
        &self,
        headers: &HeaderMap,
        minimum: Role,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, Option<AccessGuard>), AdminError> {
        self.authorize_namespace(headers, minimum, None, write, touch)
    }

    fn authorize_namespace(
        &self,
        headers: &HeaderMap,
        minimum: Role,
        namespace: Option<&str>,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, Option<AccessGuard>), AdminError> {
        let (identity, _, grants) = self.identify(headers, write, touch)?;
        grants.require(minimum, namespace)?;
        Ok((identity, grants.access_guard))
    }

    fn identify(
        &self,
        headers: &HeaderMap,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, String, Grants), AdminError> {
        if self.shared.shutdown.is_cancelled() {
            return Err(AdminError::Unavailable);
        }
        let policy = self.shared.target.as_ref().map(Access::snapshot);
        let (identity, csrf) = self.shared.sessions.get(
            headers,
            self.recovery,
            touch,
            policy.as_ref().map(|policy| policy.revision),
        )?;
        let mut grants = self.grants(&identity, policy.as_deref())?;
        if write {
            self.validate_origin(headers)?;
            let supplied = headers
                .get("x-csrf-token")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("");
            if !bool::from(supplied.as_bytes().ct_eq(csrf.as_bytes())) {
                return Err(AdminError::InvalidCsrf);
            }
            if let Some((access, snapshot)) = self.shared.target.as_ref().zip(policy) {
                grants.access_guard =
                    Some(AccessGuard::new(access.subscribe(), snapshot, None, None));
            }
        }
        Ok((identity, csrf, grants))
    }

    fn require_recent(&self, identity: &Identity) -> Result<(), AdminError> {
        if self
            .shared
            .settings
            .oidc
            .as_ref()
            .is_some_and(|oidc| !oidc.has_recent_authentication(identity))
        {
            return Err(AdminError::Reauthenticate);
        }
        Ok(())
    }

    pub(super) fn router(self) -> Router {
        let recovery_host = self
            .recovery
            .then(|| {
                let origin = self.origin();
                origin.host_str().map(|host| match origin.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_owned(),
                })
            })
            .flatten();
        let mut api = Router::new()
            .route("/session", get(me))
            .route("/session/logout", post(logout))
            .route(
                "/resources",
                get(resources)
                    .post(create_resource)
                    .put(update_resource)
                    .delete(remove_resource),
            )
            .route("/messages", get(messages))
            .route("/messages/{id}", get(message))
            .route("/deliveries/{id}/redrive", post(redrive))
            .route("/dead-letters/redrive", post(redrive_dead_letters))
            .route("/keys", get(keys).post(issue_key))
            .route("/keys/{id}/revoke", post(revoke_key))
            .route("/retention", post(prune))
            .route("/configuration", get(config_get).put(config_apply))
            .route("/statistics", get(statistics))
            .route("/configuration/validate", post(config_validate))
            .route("/configuration/revisions", get(config_history))
            .route(
                "/configuration/revisions/{id}/restore",
                post(config_restore),
            )
            .route("/roles", get(roles).put(set_role))
            .route("/audit", get(audit_log))
            .route("/telemetry/live", get(live))
            .route("/telemetry/history", get(history))
            .route("/telemetry/diagnostics", get(diagnostics));
        api = if self.recovery {
            api.route("/session/bootstrap", post(bootstrap))
        } else {
            api.route("/session/login", get(login))
                .route("/session/reauthenticate", get(reauthenticate))
                .route("/session/callback", get(callback))
        };
        let requests = self.shared.requests.clone();
        Router::new()
            .route("/admin", get(|| async { Redirect::temporary("/admin/") }))
            .route("/admin/", get(index))
            .route("/admin/assets/{name}", get(asset))
            .nest("/admin/api/v1", api)
            .layer(DefaultBodyLimit::max(512 * 1024))
            .layer(axum::middleware::from_fn(move |request, next| {
                let recovery_host = recovery_host.clone();
                let requests = requests.clone();
                async move {
                    response_headers(request, next, recovery_host.as_deref(), &requests).await
                }
            }))
            .with_state(self)
    }
}

async fn response_headers(
    request: axum::extract::Request,
    next: axum::middleware::Next,
    recovery_host: Option<&str>,
    requests: &Semaphore,
) -> Response {
    let path = request.uri().path();
    let asset = path.starts_with("/admin/assets/") && !path.ends_with(".txt");
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    let mut response = if recovery_host.is_some() && host != recovery_host {
        AdminError::Forbidden.into_response()
    } else if let Ok(_permit) = requests.try_acquire() {
        tokio::time::timeout(Duration::from_secs(12), next.run(request))
            .await
            .unwrap_or_else(|_| AdminError::Unavailable.into_response())
    } else {
        AdminError::Busy.into_response()
    };
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if asset {
            "public, max-age=31536000, immutable"
        } else {
            "no-store"
        }),
    );
    headers.insert(header::CONTENT_SECURITY_POLICY,HeaderValue::from_static(
        "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn index(State(state): State<Console>) -> Result<Response, AdminError> {
    serve_asset(
        state.shared.settings.assets.join("index.html"),
        "text/html; charset=utf-8",
    )
    .await
}
async fn asset(
    State(state): State<Console>,
    Path(name): Path<String>,
) -> Result<Response, AdminError> {
    if name.len() > 160
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        || name.starts_with('.')
    {
        return Err(AdminError::Missing);
    }
    let kind = match name.rsplit_once('.').map(|(_, ext)| ext) {
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("woff2") => "font/woff2",
        Some("png") => "image/png",
        Some("txt") => "text/plain; charset=utf-8",
        _ => return Err(AdminError::Missing),
    };
    serve_asset(state.shared.settings.assets.join("assets").join(name), kind).await
}
async fn serve_asset(path: PathBuf, kind: &'static str) -> Result<Response, AdminError> {
    let bytes = tokio::task::spawn_blocking(move || {
        let file = std::fs::File::open(path)?;
        let mut bytes = Vec::new();
        file.take(4 * 1024 * 1024 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(io::Error::other("oversized console asset"));
        }
        Ok::<_, io::Error>(bytes)
    })
    .await
    .map_err(|_| AdminError::Unavailable)?
    .map_err(|_| AdminError::Unavailable)?;
    Ok(([(header::CONTENT_TYPE, kind)], bytes).into_response())
}

fn with_cookie(body: impl IntoResponse, cookie: &str) -> Result<Response, AdminError> {
    let mut response = body.into_response();
    response.headers_mut().append(
        header::SET_COOKIE,
        HeaderValue::from_str(cookie).map_err(|_| AdminError::Unavailable)?,
    );
    Ok(response)
}

async fn me(State(state): State<Console>, headers: HeaderMap) -> Response {
    let signed_in = state.identify(&headers, false, false);
    let response = match signed_in {
        Ok((identity, csrf, grants)) if grants.highest().is_some() => {
            let can_issue_keys = state
                .shared
                .target
                .as_ref()
                .is_none_or(|access| access.api_key_config().enabled);
            let key_ttl_seconds = state
                .shared
                .target
                .as_ref()
                .map(|access| access.api_key_config().max_ttl.as_secs());
            json!({"signedIn":true,"actor":identity.label(),"role":grants.highest(),"csrf":csrf,
                "brokerRole": grants.broker,
                "namespaceRoles": grants.namespaces.into_iter().collect::<std::collections::BTreeMap<_, _>>(),
                "managedPolicy": state.shared.target.is_some(),
                "canIssueKeys": can_issue_keys, "keyTtlSeconds": key_ttl_seconds})
        }
        _ => {
            json!({"signedIn":false,"oidc":!state.recovery&&state.shared.settings.oidc.is_some(),"recovery":state.recovery})
        }
    };
    Json(response).into_response()
}
async fn login(State(state): State<Console>) -> Result<Response, AdminError> {
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let (url, cookie) = state.shared.sessions.start_oidc(oidc, None).await?;
    with_cookie(Redirect::temporary(url.as_str()), &cookie)
}
async fn reauthenticate(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Response, AdminError> {
    let (identity, _, grants) = state.identify(&headers, false, false)?;
    if grants.highest() != Some(Role::Admin) {
        return Err(AdminError::Forbidden);
    }
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let (url, cookie) = state
        .shared
        .sessions
        .start_oidc(oidc, Some(identity))
        .await?;
    with_cookie(Redirect::temporary(url.as_str()), &cookie)
}
async fn callback(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<session::Callback>,
) -> Result<Response, AdminError> {
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let identity = state
        .shared
        .sessions
        .finish_oidc(oidc, &headers, query)
        .await?;
    let policy = state.shared.target.as_ref().map(Access::snapshot);
    if state
        .grants(&identity, policy.as_deref())?
        .highest()
        .is_none()
    {
        return Err(AdminError::Forbidden);
    }
    record(&state, &identity, "login", "oidc".to_owned()).await?;
    if let Some((access, policy)) = state.shared.target.as_ref().zip(policy.as_ref())
        && access.snapshot().revision != policy.revision
    {
        return Err(AdminError::Unauthorized);
    }
    let cookie = state.shared.sessions.replace_session(
        identity,
        false,
        true,
        policy.as_ref().map(|policy| policy.revision),
        &headers,
    )?;
    with_cookie(Redirect::to("/admin/"), &cookie)
}
#[derive(Deserialize)]
struct Bootstrap {
    token: String,
}
async fn bootstrap(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Bootstrap>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let cookie = state.shared.sessions.bootstrap(
        &input.token,
        state.shared.bootstrap.as_ref().ok_or(AdminError::Missing)?,
        state.origin().scheme() == "https",
    )?;
    record(
        &state,
        &Identity {
            issuer: String::new(),
            subject: "bootstrap".into(),
            authenticated_at: None,
        },
        "login",
        "recovery".to_owned(),
    )
    .await?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}
async fn logout(State(state): State<Console>, headers: HeaderMap) -> Result<Response, AdminError> {
    state.identify(&headers, true, false)?;
    let cookie = state.shared.sessions.logout(
        &headers,
        state.recovery,
        state.origin().scheme() == "https",
    )?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}

fn make_audit(identity: &Identity, action: &'static str, target: String) -> Audit {
    Audit {
        actor: identity.label(),
        action,
        target,
    }
}
async fn record(
    state: &Console,
    identity: &Identity,
    action: &'static str,
    target: String,
) -> Result<(), AdminError> {
    let audit = make_audit(identity, action, target);
    state
        .shared
        .store
        .administer(move |store| store.audit(&audit).map(|()| ((), false)))
        .await?;
    Ok(())
}

#[derive(Deserialize)]
struct CatalogQuery {
    kind: ResourceKind,
    namespace: Option<String>,
    topic: Option<String>,
    after: Option<String>,
    #[serde(default)]
    counts: bool,
}
async fn resources(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<CatalogQuery>,
) -> Result<Json<Value>, AdminError> {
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
    Ok(Json(state.shared.reader.read(move|db|{
        let db = db.transaction()?;
        let sql=match query.kind {
            ResourceKind::Namespace=>"SELECT name,name,NULL,name FROM namespaces
                WHERE name>?3 AND ?1 IS NULL AND ?2 IS NULL
                AND (?4 IS NULL OR name IN (SELECT value FROM json_each(?4))) ORDER BY name LIMIT 101",
            ResourceKind::Queue=>"SELECT namespace,name,NULL,namespace||'/'||name FROM queues
                WHERE (?1 IS NULL OR namespace=?1) AND ?2 IS NULL AND namespace||'/'||name>?3
                AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4))) ORDER BY namespace||'/'||name LIMIT 101",
            ResourceKind::Topic=>"SELECT namespace,name,NULL,namespace||'/'||name FROM topics
                WHERE (?1 IS NULL OR namespace=?1) AND ?2 IS NULL AND namespace||'/'||name>?3
                AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4))) ORDER BY namespace||'/'||name LIMIT 101",
            ResourceKind::Subscription=>"SELECT namespace,name,topic_name,namespace||'/'||topic_name||'/'||name FROM subscriptions
                WHERE (?1 IS NULL OR namespace=?1) AND (?2 IS NULL OR topic_name=?2)
                AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4)))
                AND namespace||'/'||topic_name||'/'||name>?3 ORDER BY namespace||'/'||topic_name||'/'||name LIMIT 101",
        };
        let mut rows=db.prepare(sql)?.query_map(params![query.namespace,query.topic,query.after.unwrap_or_default(),allowed],|row|{
            Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,Option<String>>(2)?,row.get::<_,String>(3)?))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let next=if rows.len()==101 { rows.pop();rows.last().map(|row|row.3.clone()) }else{None};
        let mut items=rows.iter().map(|(namespace,name,topic,_)|{
            let filters=if let Some(topic)=&topic{
                db.prepare("SELECT pattern FROM subscription_filters WHERE namespace=?1 AND topic_name=?2
                    AND subscription_name=?3 ORDER BY position")?.query_map(params![namespace,topic,name],|row|row.get::<_,String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            }else{Vec::new()};
            Ok(json!({"kind":query.kind.label(),"namespace":namespace,"name":name,"topic":topic,"filters":filters}))
        }).collect::<rusqlite::Result<Vec<_>>>()?;
        let sampled_at = if query.counts {
            let counts = rows.into_iter().map(|(namespace, name, topic, _)| {
                let scope = match query.kind {
                    ResourceKind::Namespace => Scope { namespace: Some(namespace), ..Scope::default() },
                    ResourceKind::Subscription => Scope { namespace: Some(namespace), kind: Some("subscription".into()), name: topic, subscription: Some(name) },
                    kind => Scope { namespace: Some(namespace), kind: Some(kind.label().into()), name: Some(name), subscription: None },
                };
                inspect::catalog_counts(&db, &scope)
            }).collect::<rusqlite::Result<Vec<_>>>();
            match counts {
                Ok(counts) => {
                    for (item, count) in items.iter_mut().zip(counts) {
                        item["counts"] = count;
                    }
                    Some(now_ms())
                }
                Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted) => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        Ok(json!({"items":items,"nextAfter":next,"sampledAtMs":sampled_at}))
    }).await?))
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
        .administer(move |store| {
            store
                .resource(resource, filters, replace, false, &audit)
                .map(|()| ((), false))
        })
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

async fn messages(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<MessageQuery>,
) -> Result<Json<Value>, AdminError> {
    let (_, _, grants) = state.identify(&headers, false, true)?;
    query.validate()?;
    if let Some(namespace) = &query.scope.namespace {
        grants.require(Role::Viewer, Some(namespace))?;
    }
    let allowed = grants.allowed_namespaces(Role::Viewer)?;
    Ok(Json(
        state
            .shared
            .reader
            .read(move |db| inspect::messages(db, query, allowed))
            .await?,
    ))
}

#[derive(Deserialize)]
struct DetailQuery {
    #[serde(default)]
    payload: bool,
    before: Option<i64>,
}
async fn message(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Query(query): Query<DetailQuery>,
) -> Result<Json<Value>, AdminError> {
    let role = if query.payload {
        Role::Operator
    } else {
        Role::Viewer
    };
    let (actor, _, grants) = state.identify(&headers, false, true)?;
    let allowed = grants.allowed_namespaces(role)?;
    if id <= 0 || query.before.is_some_and(|id| id <= 0) {
        return Err(AdminError::Invalid("Invalid message identifier."));
    }
    let data = state
        .shared
        .reader
        .read(move |db| {
            inspect::message(
                db,
                id,
                query.payload,
                query.before.unwrap_or(i64::MAX),
                allowed,
            )
        })
        .await?
        .ok_or(AdminError::Missing)?;
    if query.payload {
        record(&state, &actor, "message.payload", id.to_string()).await?;
    }
    Ok(Json(data))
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
        .administer(move |store| store.redrive(&[id], false, &actor, allowed.as_deref()))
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
    let mut sources = Vec::with_capacity(input.delivery_ids.len());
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
        .administer(move |store| {
            store.redrive(&sources, input.remove_source, &actor, allowed.as_deref())
        })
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

#[derive(Deserialize)]
struct KeyList {
    namespace: String,
    after: Option<String>,
}
async fn keys(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<KeyList>,
) -> Result<Json<Value>, AdminError> {
    state.authorize_namespace(&headers, Role::Admin, Some(&query.namespace), false, true)?;
    if !valid_name(&query.namespace)
        || query
            .after
            .as_ref()
            .is_some_and(|id| ApiKeyId::try_from_wire(id).is_err())
    {
        return Err(AdminError::Invalid("Invalid API key query."));
    }
    let target_access = state.shared.target.is_some();
    let policy = state
        .shared
        .target
        .as_ref()
        .map(|access| access.snapshot().authorization.clone())
        .unwrap_or_else(|| state.shared.config.active.borrow().authorization.clone());
    let enabled = state
        .shared
        .target
        .as_ref()
        .is_none_or(|access| access.api_key_config().enabled);
    Ok(Json(state.shared.reader.read(move|db|{
        let applications = policy.identities()
            .filter(|identity| identity.namespace().as_str() == query.namespace)
            .map(|identity| identity.application().as_str())
            .collect::<HashSet<_>>();
        let mut query_sql=db.prepare("SELECT id,application,created_at_unix_ms,revoked_at_unix_ms,expires_at_unix_ms FROM api_keys
            WHERE namespace=?1 AND id>?2 ORDER BY id LIMIT 101")?;
        let now = now_ms();
        let mut items=query_sql.query_map(params![query.namespace,query.after.unwrap_or_default()],|row|{
            let application = row.get::<_, String>(1)?;
            let revoked = row.get::<_, Option<i64>>(3)?;
            let expires = row.get::<_, Option<i64>>(4)?;
            let status = if revoked.is_some() {
                "revoked"
            } else if expires.is_some_and(|expires| expires <= now) {
                "expired"
            } else if !enabled || (target_access && expires.is_none()) {
                "disabled"
            } else if !applications.contains(application.as_str()) {
                "no_policy"
            } else {
                "valid"
            };
            Ok(json!({
                "keyId":row.get::<_,String>(0)?,"application":application,
                "createdAtMs":row.get::<_,i64>(2)?,"revokedAtMs":revoked,"expiresAtMs":expires,"status":status
            }))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let next=if items.len()==101{items.pop();items.last().map(|item|item["keyId"].clone())}else{None};
        Ok(json!({"items":items,"nextAfter":next,"sampledAtMs":now}))
    }).await?))
}
#[derive(Deserialize)]
struct KeyIssue {
    namespace: String,
    application: String,
}
async fn issue_key(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<KeyIssue>,
) -> Result<Json<Value>, AdminError> {
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(&input.namespace), true, true)?;
    state.require_recent(&actor)?;
    let namespace = input
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let application = input
        .application
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid application."))?;
    let audit = make_audit(
        &actor,
        "key.issue",
        format!("{}/{}", input.namespace, input.application),
    );
    let issued = if let Some(target) = &state.shared.target {
        let keys = target.api_key_config();
        if !keys.enabled {
            return Err(AdminError::Forbidden);
        }
        let target = target.clone();
        let ttl = keys.max_ttl;
        state
            .shared
            .store
            .with_access_guard(access_guard)
            .administer(move |store| {
                if !target
                    .snapshot()
                    .authorization
                    .identities()
                    .any(|identity| {
                        identity.namespace() == &namespace && identity.application() == &application
                    })
                {
                    return Ok((None, false));
                }
                store
                    .issue_api_key(&namespace, application, ttl, &audit)
                    .map(|key| (Some(key), false))
            })
            .await?
            .ok_or(AdminError::Invalid("The application has no active policy."))?
    } else {
        state
            .shared
            .store
            .with_access_guard(access_guard)
            .administer(move |store| {
                store
                    .create_api_key_audited(&namespace, application, Some(&audit))
                    .map(|key| (key, false))
            })
            .await?
    };
    Ok(Json(
        json!({"keyId":issued.info.id.to_wire_string(),"apiKey":issued.credential.to_wire_string(),
            "expiresAtMs": issued.info.expires_at.and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .and_then(|duration| i64::try_from(duration.as_millis()).ok())}),
    ))
}
async fn revoke_key(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<KeyList>,
) -> Result<StatusCode, AdminError> {
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(&query.namespace), true, true)?;
    state.require_recent(&actor)?;
    let namespace = query
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let key = ApiKeyId::try_from_wire(&id).map_err(|_| AdminError::Invalid("Invalid key ID."))?;
    let audit = make_audit(&actor, "key.revoke", format!("{}/{id}", query.namespace));
    state
        .shared
        .store
        .with_access_guard(access_guard)
        .revoke_api_key_audited(namespace, key, audit)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Prune {
    namespace: String,
    completed_before_unix_ms: i64,
    after_message_id: String,
    scan_limit: usize,
    dry_run: bool,
}
async fn prune(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Prune>,
) -> Result<Json<Value>, AdminError> {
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
    let options = PruneOptions {
        completed_before_unix_ms: input.completed_before_unix_ms,
        after_message_id: input
            .after_message_id
            .parse()
            .map_err(|_| AdminError::Invalid("Invalid message ID."))?,
        scan_limit: input.scan_limit,
        dry_run: input.dry_run,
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
        .administer(move |store| {
            store
                .prune_audited(&namespace, options, Some(&audit))
                .map(|pruned| (pruned, false))
        })
        .await?;
    serde_json::to_value(result)
        .map(Json)
        .map_err(|_| AdminError::Unavailable)
}

async fn config_get(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    let config = state.shared.config.revision.lock().await.clone();
    Ok(Json(
        json!({"configuration":config,"deployment":state.shared.deployment,
        "monitoringFile":state.shared.config.monitoring_file(),
        "limits":{"leaseSeconds":30,"maxAttempts":5,"brokerRequestsPerSecond":100,
            "applicationRequestsPerSecond":20,"httpBatchSize":16,"payloadBytes":262144}}),
    ))
}
async fn statistics(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    Ok(Json(state.statistics.response()))
}
async fn config_validate(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(document): Json<Document>,
) -> Result<StatusCode, AdminError> {
    state.authorize(&headers, Role::Admin, true, true)?;
    state.shared.config.validate(&document).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
struct RevisionInput {
    revision: i64,
    document: Document,
}
async fn config_apply(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<RevisionInput>,
) -> Result<Json<configuration::Revision>, AdminError> {
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    state.require_recent(&actor)?;
    let audit = make_audit(&actor, "configuration.apply", input.revision.to_string());
    Ok(Json(
        state
            .shared
            .config
            .apply(input.revision, input.document, audit, access_guard)
            .await?,
    ))
}
async fn config_history(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    Ok(Json(state.shared.reader.read(|db|{
        let mut statement=db.prepare("SELECT revision,saved_at_ms,actor FROM admin_config ORDER BY revision DESC LIMIT 50")?;
        let rows=statement.query_map([],|row|Ok(json!({"revision":row.get::<_,i64>(0)?,
            "savedAtMs":row.get::<_,i64>(1)?,"actor":row.get::<_,String>(2)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"items":rows}))
    }).await?))
}
#[derive(Deserialize)]
struct RestoreInput {
    revision: i64,
}
async fn config_restore(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Json(input): Json<RestoreInput>,
) -> Result<Json<configuration::Revision>, AdminError> {
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    state.require_recent(&actor)?;
    let document = state
        .shared
        .reader
        .read(move |db| {
            db.query_row(
                "SELECT document FROM admin_config WHERE revision=?1",
                [id],
                |row| row.get::<_, String>(0),
            )
            .optional()
        })
        .await?
        .ok_or(AdminError::Missing)?;
    let document = serde_json::from_str(&document).map_err(|_| AdminError::Unavailable)?;
    let audit = make_audit(&actor, "configuration.restore", id.to_string());
    Ok(Json(
        state
            .shared
            .config
            .apply(input.revision, document, audit, access_guard)
            .await?,
    ))
}
async fn roles(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    let mut items = if let Some(target) = &state.shared.target {
        target
            .snapshot()
            .all_console_grants()
            .map(|(issuer, subject, grant)| {
                json!({"issuer":issuer,"subject":subject,"role":Role::from(grant.role),
                    "namespace":grant.namespace.as_ref().map(|namespace| namespace.as_str())})
            })
            .collect::<Vec<_>>()
    } else {
        state
            .shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?
            .iter()
            .map(|((issuer, subject), role)| json!({"issuer":issuer,"subject":subject,"role":role}))
            .collect::<Vec<_>>()
    };
    items.sort_by(|first, last| first["subject"].as_str().cmp(&last["subject"].as_str()));
    Ok(Json(
        json!({"items":items,"issuer":state.shared.settings.oidc.as_ref().map(session::Oidc::issuer)}),
    ))
}
#[derive(Deserialize)]
struct RoleInput {
    subject: String,
    role: Option<Role>,
}
async fn set_role(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<RoleInput>,
) -> Result<StatusCode, AdminError> {
    tokio::spawn(update_role(state, headers, input))
        .await
        .map_err(|_| AdminError::Unavailable)?
}

async fn update_role(
    state: Console,
    headers: HeaderMap,
    input: RoleInput,
) -> Result<StatusCode, AdminError> {
    let _updates = state.shared.role_updates.lock().await;
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    if state.shared.target.is_some() {
        return Err(AdminError::Forbidden);
    }
    let issuer = state
        .shared
        .settings
        .oidc
        .as_ref()
        .map(session::Oidc::issuer)
        .ok_or(AdminError::Invalid("Configure an OIDC issuer first."))?
        .to_owned();
    if !valid_subject(&input.subject) {
        return Err(AdminError::Invalid("Invalid OIDC subject."));
    }
    let key = (issuer, input.subject);
    {
        let roles = state
            .shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?;
        if roles.len() >= 256 && input.role.is_some() && !roles.contains_key(&key) {
            return Err(AdminError::Busy);
        }
        if !state.recovery
            && input.role != Some(Role::Admin)
            && roles.get(&key) == Some(&Role::Admin)
            && roles
                .iter()
                .filter(|((issuer, _), role)| **role == Role::Admin && issuer == &key.0)
                .count()
                == 1
        {
            return Err(AdminError::Conflict(
                "At least one OIDC administrator must remain.",
            ));
        }
    }
    let target = key.clone();
    let audit = make_audit(&actor, "role.change", format!("{} · {}", key.0, key.1));
    let role = input.role;
    state
        .shared
        .store
        .with_access_guard(access_guard)
        .administer(move |store| {
            store
                .set_role(&target.0, &target.1, role.map(Role::wire), &audit)
                .map(|()| ((), false))
        })
        .await?;
    let mut roles = state
        .shared
        .roles
        .write()
        .map_err(|_| AdminError::Unavailable)?;
    if roles.get(&key).copied() != role {
        state.shared.sessions.invalidate(&key.0, &key.1)?;
    }
    if let Some(role) = role {
        roles.insert(key, role);
    } else {
        roles.remove(&key);
    }
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
struct AuditQuery {
    before: Option<i64>,
    actor: Option<String>,
    action: Option<String>,
    target: Option<String>,
}
async fn audit_log(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<AuditQuery>,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    if [&query.actor, &query.action, &query.target]
        .into_iter()
        .flatten()
        .any(|value| value.len() > 512 || value.chars().any(char::is_control))
    {
        return Err(AdminError::Invalid("Invalid audit filter."));
    }
    Ok(Json(state.shared.reader.read(move|db|{
        let mut query_sql=db.prepare("SELECT id,time_ms,actor,action,target FROM admin_audit
            WHERE id<?1 AND (?2 IS NULL OR instr(lower(actor),lower(?2))>0)
            AND (?3 IS NULL OR instr(lower(action),lower(?3))>0)
            AND (?4 IS NULL OR instr(lower(target),lower(?4))>0) ORDER BY id DESC LIMIT 101")?;
        let mut items=query_sql.query_map(params![query.before.unwrap_or(i64::MAX),query.actor,query.action,query.target],|row|Ok(json!({
            "id":row.get::<_,i64>(0)?.to_string(),"timeMs":row.get::<_,i64>(1)?,"actor":row.get::<_,String>(2)?,
            "action":row.get::<_,String>(3)?,"target":row.get::<_,String>(4)?
        })))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let next=if items.len()==101{items.pop();items.last().map(|item|item["id"].clone())}else{None};
        Ok(json!({"items":items,"nextBefore":next}))
    }).await?))
}

async fn live(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(scope): Query<Scope>,
) -> Result<Response, AdminError> {
    scope.validate()?;
    let (_, _, grants) = state.identify(&headers, false, false)?;
    grants.require(Role::Viewer, scope.namespace.as_deref())?;
    let target = state.shared.target.as_ref().map(Access::subscribe);
    let permit = state
        .shared
        .streams
        .clone()
        .try_acquire_owned()
        .map_err(|_| AdminError::Busy)?;
    let events = stream::unfold(
        (
            state,
            headers,
            scope,
            target,
            permit,
            tokio::time::interval(telemetry::INTERVAL),
        ),
        |(state, headers, scope, mut target, permit, mut ticks)| async move {
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            tokio::select! {
                _=state.shared.shutdown.cancelled()=>return None,
                _=async {
                    if let Some(policy) = &mut target {
                        let _ = policy.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }=>return None,
                _=ticks.tick()=>{},
            }
            let (_, _, grants) = state.identify(&headers, false, false).ok()?;
            grants
                .require(Role::Viewer, scope.namespace.as_deref())
                .ok()?;
            let mut value = state.shared.telemetry.live(scope.clone()).await.ok()?;
            if scope.kind.is_some() {
                value["targetHistoryEnabled"] =
                    json!(state.shared.config.active.borrow().history.contains(&scope));
            }
            state
                .authorize_namespace(
                    &headers,
                    Role::Viewer,
                    scope.namespace.as_deref(),
                    false,
                    false,
                )
                .ok()?;
            if grants.broker.is_some() {
                value["ready"] = json!(state.shared.health.ready(&state.shared.shutdown));
            } else if let Some(sample) = value.as_object_mut() {
                sample.remove("global");
            }
            let event = Event::default().event("sample").data(value.to_string());
            Some((
                Ok::<_, std::convert::Infallible>(event),
                (state, headers, scope, target, permit, ticks),
            ))
        },
    );
    Ok(Sse::new(events)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
        .into_response())
}
#[derive(Deserialize)]
struct HistoryQuery {
    #[serde(flatten)]
    scope: Scope,
    #[serde(default, deserialize_with = "query_number")]
    minutes: Option<i64>,
}
async fn history(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<Value>, AdminError> {
    query.scope.validate()?;
    state.authorize_namespace(
        &headers,
        Role::Viewer,
        query.scope.namespace.as_deref(),
        false,
        true,
    )?;
    let minutes = query.minutes.unwrap_or(60);
    if !(1..=1440).contains(&minutes) {
        return Err(AdminError::Invalid(
            "Select a window between 1 minute and 24 hours.",
        ));
    }
    Ok(Json(
        state.shared.telemetry.history(query.scope, minutes).await?,
    ))
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiagnosticQuery {
    kind: String,
    level: Option<String>,
    trace_id: Option<String>,
    before: Option<i64>,
}
async fn diagnostics(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DiagnosticQuery>,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Viewer, false, true)?;
    if !matches!(query.kind.as_str(), "log" | "trace")
        || query
            .level
            .as_deref()
            .is_some_and(|level| !matches!(level, "INFO" | "WARN" | "ERROR"))
        || query
            .trace_id
            .as_ref()
            .is_some_and(|id| id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err(AdminError::Invalid("Invalid diagnostic filter."));
    }
    Ok(Json(
        state
            .shared
            .telemetry
            .diagnostics(
                query.kind,
                query.level,
                query.trace_id,
                query.before.unwrap_or(i64::MAX),
            )
            .await?,
    ))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn query_number<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    Option::<String>::deserialize(deserializer)?
        .map(|value| value.parse().map_err(serde::de::Error::custom))
        .transpose()
}
fn valid_name(name: &str) -> bool {
    name.parse::<super::message::EntityName>().is_ok()
}
fn valid_subject(subject: &str) -> bool {
    (1..=256).contains(&subject.len()) && !subject.chars().any(char::is_control)
}
fn read_bounded(reader: &mut impl Read, limit: u64) -> io::Result<String> {
    let mut contents = String::new();
    reader.take(limit + 1).read_to_string(&mut contents)?;
    if contents.len() as u64 > limit {
        return Err(io::Error::other(
            "Administrative input exceeds its size limit.",
        ));
    }
    Ok(contents)
}
