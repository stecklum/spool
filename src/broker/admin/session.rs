use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use axum::http::{HeaderMap, header};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, Validation, decode, decode_header};
use reqwest::{Client, Url};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::OnceCell;

use crate::{
    broker::{
        access::OidcConfig,
        security::oauth2::{JwksProvider, OAuth2Error, safe_https},
    },
    config::ApiToken,
};

use super::{AdminError, authorization::PrivilegedAuthentication};

const IDLE: Duration = Duration::from_secs(30 * 60);
const ABSOLUTE: Duration = Duration::from_secs(8 * 60 * 60);
const RECOVERY: Duration = Duration::from_secs(15 * 60);
const FLOW: Duration = Duration::from_secs(5 * 60);
const SESSION_COOKIE: &str = "spool_admin";
const RECOVERY_COOKIE: &str = "spool_recovery";
const FLOW_COOKIE: &str = "spool_oidc";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Role {
    Viewer,
    Operator,
    Admin,
}

impl Role {
    pub(super) fn wire(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }
}

#[derive(Clone)]
pub(super) struct Identity {
    pub issuer: String,
    pub subject: String,
    pub authenticated_at: Option<u64>,
    pub local_generation: Option<i64>,
}

impl Identity {
    pub(super) fn label(&self) -> String {
        if self.issuer.is_empty() {
            "local-bootstrap".to_owned()
        } else if self.local_generation.is_some() {
            "local:admin".to_owned()
        } else {
            format!("{} · {}", self.issuer, self.subject)
        }
    }
}

pub(super) struct Session {
    pub identity: Identity,
    pub csrf: String,
    created: Instant,
    last_used: Instant,
    policy_revision: Option<i64>,
}

struct Flow {
    created: Instant,
    started_at: u64,
    step_up: Option<Identity>,
    state: String,
    nonce: String,
    verifier: String,
}

pub(super) struct Sessions {
    sessions: Mutex<HashMap<[u8; 32], Session>>,
    flows: Mutex<HashMap<[u8; 32], Flow>>,
    attempts: Mutex<Vec<Instant>>,
    idle: Duration,
    absolute: Duration,
}

impl Default for Sessions {
    fn default() -> Self {
        Self::new(IDLE, ABSOLUTE)
    }
}

impl Sessions {
    pub(super) fn new(idle: Duration, absolute: Duration) -> Self {
        Self {
            sessions: Mutex::default(),
            flows: Mutex::default(),
            attempts: Mutex::default(),
            idle,
            absolute,
        }
    }

    #[cfg(test)]
    pub(super) fn new_session(
        &self,
        identity: Identity,
        recovery: bool,
        secure: bool,
    ) -> Result<String, AdminError> {
        self.replace_session(identity, recovery, secure, None, &HeaderMap::new())
    }

    pub(super) fn replace_session(
        &self,
        identity: Identity,
        recovery: bool,
        secure: bool,
        policy_revision: Option<i64>,
        headers: &HeaderMap,
    ) -> Result<String, AdminError> {
        let now = Instant::now();
        let token = random()?;
        let csrf = random()?;
        let name = if recovery {
            RECOVERY_COOKIE
        } else {
            SESSION_COOKIE
        };
        let mut sessions = self.sessions.lock().map_err(|_| AdminError::Unavailable)?;
        sessions.retain(|_, session| {
            self.live(session, now)
                && !session
                    .identity
                    .local_generation
                    .zip(identity.local_generation)
                    .is_some_and(|(issued, active)| issued < active)
                && !session
                    .policy_revision
                    .zip(policy_revision)
                    .is_some_and(|(issued, active)| issued < active)
        });
        if let Ok(value) = read_cookie(headers, name) {
            sessions.remove(&digest(&value));
        }
        if sessions.len() >= 256 {
            return Err(AdminError::Busy);
        }
        sessions.insert(
            digest(&token),
            Session {
                identity,
                csrf,
                created: now,
                last_used: now,
                policy_revision,
            },
        );
        Ok(cookie(
            name,
            &token,
            if recovery { RECOVERY } else { self.absolute },
            secure,
        ))
    }

    pub(super) fn get(
        &self,
        headers: &HeaderMap,
        recovery: bool,
        touch: bool,
        policy_revision: Option<i64>,
    ) -> Result<(Identity, String), AdminError> {
        let key = digest(&read_cookie(
            headers,
            if recovery {
                RECOVERY_COOKIE
            } else {
                SESSION_COOKIE
            },
        )?);
        let mut sessions = self.sessions.lock().map_err(|_| AdminError::Unavailable)?;
        let now = Instant::now();
        let session = sessions
            .get_mut(&key)
            .filter(|session| {
                self.live(session, now)
                    && session.policy_revision == policy_revision
                    && session.identity.issuer.is_empty() == recovery
            })
            .ok_or(AdminError::Unauthorized)?;
        if touch {
            session.last_used = now;
        }
        Ok((session.identity.clone(), session.csrf.clone()))
    }

    fn live(&self, session: &Session, now: Instant) -> bool {
        if session.identity.issuer.is_empty() {
            now.duration_since(session.created) < RECOVERY
        } else {
            now.duration_since(session.created) < self.absolute
                && now.duration_since(session.last_used) < self.idle
        }
    }

    pub(super) fn invalidate(&self, issuer: &str, subject: &str) -> Result<(), AdminError> {
        self.sessions
            .lock()
            .map_err(|_| AdminError::Unavailable)?
            .retain(|_, entry| {
                entry.identity.issuer != issuer || entry.identity.subject != subject
            });
        Ok(())
    }

    pub(super) fn logout(
        &self,
        headers: &HeaderMap,
        recovery: bool,
        secure: bool,
    ) -> Result<String, AdminError> {
        let name = if recovery {
            RECOVERY_COOKIE
        } else {
            SESSION_COOKIE
        };
        if let Ok(value) = read_cookie(headers, name) {
            self.sessions
                .lock()
                .map_err(|_| AdminError::Unavailable)?
                .remove(&digest(&value));
        }
        Ok(cookie(name, "", Duration::ZERO, secure))
    }

    pub(super) fn bootstrap(
        &self,
        supplied: &str,
        expected: &ApiToken,
        secure: bool,
    ) -> Result<String, AdminError> {
        let now = Instant::now();
        let mut attempts = self.attempts.lock().map_err(|_| AdminError::Unavailable)?;
        attempts.retain(|attempt| now.duration_since(*attempt) < Duration::from_secs(60));
        if attempts.len() >= 12 {
            return Err(AdminError::Busy);
        }
        if !bool::from(supplied.as_bytes().ct_eq(expected.as_bytes())) {
            attempts.push(now);
            return Err(AdminError::Unauthorized);
        }
        self.replace_session(
            Identity {
                issuer: String::new(),
                subject: "bootstrap".into(),
                authenticated_at: None,
                local_generation: None,
            },
            true,
            secure,
            None,
            &HeaderMap::new(),
        )
    }

    pub(super) async fn start_oidc(
        &self,
        oidc: &Oidc,
        step_up: Option<Identity>,
    ) -> Result<(Url, String), AdminError> {
        let metadata = oidc.metadata().await?;
        let flow = Flow {
            created: Instant::now(),
            started_at: unix_now(),
            step_up,
            state: random()?,
            nonce: random()?,
            verifier: random()?,
        };
        let mut url = metadata.authorize.clone();
        let challenge = URL_SAFE_NO_PAD.encode(digest(&flow.verifier));
        url.query_pairs_mut().extend_pairs([
            ("response_type", "code"),
            ("scope", "openid"),
            ("client_id", &oidc.client_id),
            ("redirect_uri", oidc.callback.as_str()),
            ("state", &flow.state),
            ("nonce", &flow.nonce),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
        ]);
        if flow.step_up.is_some() {
            let assurance = oidc.assurance.as_ref().ok_or(AdminError::Missing)?;
            url.query_pairs_mut()
                .append_pair("prompt", "login")
                .append_pair("max_age", "0")
                .append_pair("acr_values", &assurance.acr);
        }
        let token = random()?;
        let mut flows = self.flows.lock().map_err(|_| AdminError::Unavailable)?;
        flows.retain(|_, flow| flow.created.elapsed() < FLOW);
        if flows.len() >= 128 {
            return Err(AdminError::Busy);
        }
        flows.insert(digest(&token), flow);
        Ok((url, cookie(FLOW_COOKIE, &token, FLOW, true)))
    }

    pub(super) async fn finish_oidc(
        &self,
        oidc: &Oidc,
        headers: &HeaderMap,
        query: Callback,
    ) -> Result<(Identity, bool), AdminError> {
        let token = read_cookie(headers, FLOW_COOKIE)?;
        let flow = self
            .flows
            .lock()
            .map_err(|_| AdminError::Unavailable)?
            .remove(&digest(&token))
            .filter(|flow| flow.created.elapsed() < FLOW)
            .ok_or(AdminError::Unauthorized)?;
        let state = query.state.ok_or(AdminError::Unauthorized)?;
        if state.len() != flow.state.len()
            || !bool::from(state.as_bytes().ct_eq(flow.state.as_bytes()))
        {
            return Err(AdminError::Unauthorized);
        }
        let code = query
            .code
            .filter(|code| !code.is_empty() && code.len() <= 4096)
            .ok_or(AdminError::Unauthorized)?;
        let identity = oidc.exchange(&code, &flow).await?;
        Ok((identity, flow.step_up.is_some()))
    }
}

fn random() -> Result<String, AdminError> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| AdminError::Unavailable)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn cookie(name: &str, value: &str, age: Duration, secure: bool) -> String {
    format!(
        "{name}={value}; Path=/admin; Max-Age={}; HttpOnly; SameSite=Lax{}",
        age.as_secs(),
        if secure { "; Secure" } else { "" }
    )
}

fn read_cookie(headers: &HeaderMap, name: &str) -> Result<String, AdminError> {
    let mut values = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|header| header.to_str().ok())
        .flat_map(|header| header.split(';'))
        .filter_map(|field| field.trim().split_once('='))
        .filter(|(candidate, _)| *candidate == name);
    let value = values
        .next()
        .map(|(_, value)| value)
        .filter(|value| {
            value.len() == 43
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
        .ok_or(AdminError::Unauthorized)?;
    if values.next().is_some() {
        return Err(AdminError::Unauthorized);
    }
    Ok(value.into())
}

#[derive(Deserialize)]
pub(super) struct Callback {
    code: Option<String>,
    state: Option<String>,
}

pub(in crate::broker) struct Settings {
    pub origin: Url,
    pub recovery: Option<(SocketAddr, Url)>,
    pub assets: PathBuf,
    pub(super) oidc: Option<Oidc>,
    pub(in crate::broker) outbound: Vec<String>,
    pub(super) idle: Duration,
    pub(super) absolute: Duration,
    pub(super) privileged_auth: PrivilegedAuthentication,
}

impl Settings {
    pub(in crate::broker) fn for_local() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (assets, outbound) = assets_and_outbound()?;
        Ok(Self {
            origin: Url::parse("http://127.0.0.1:3001")?,
            recovery: None,
            assets,
            oidc: None,
            outbound,
            idle: IDLE,
            absolute: ABSOLUTE,
            privileged_auth: PrivilegedAuthentication::from_env()?,
        })
    }

    pub(in crate::broker) fn for_target(
        origin: &Url,
        config: &OidcConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let origin = public_origin(origin.as_str())?;
        let oidc = Oidc::new(
            &origin,
            &config.issuer,
            config.client_id.clone(),
            &config.client_secret_file,
            Some(Assurance {
                max_age: config.privileged_max_auth_age,
                acr: config.privileged_acr.clone(),
            }),
        )?;
        let (assets, outbound) = assets_and_outbound()?;
        Ok(Self {
            origin,
            recovery: None,
            assets,
            oidc: Some(oidc),
            outbound,
            idle: config.idle_timeout,
            absolute: config.absolute_timeout,
            privileged_auth: PrivilegedAuthentication::from_env()?,
        })
    }

    pub(in crate::broker) fn from_env()
    -> Result<Option<Self>, Box<dyn std::error::Error + Send + Sync>> {
        let setting = |key| std::env::var(key).ok().filter(|value| !value.is_empty());
        match setting("SPOOL_ADMIN_ENABLED").as_deref() {
            None | Some("0") => return Ok(None),
            Some("1") => {}
            Some(_) => return Err("SPOOL_ADMIN_ENABLED must be 0 or 1".into()),
        }
        let origin = public_origin(
            setting("SPOOL_ADMIN_ORIGIN")
                .as_deref()
                .unwrap_or("http://127.0.0.1:3000"),
        )?;
        let recovery = match (
            setting("SPOOL_ADMIN_RECOVERY_BIND"),
            setting("SPOOL_ADMIN_RECOVERY_ORIGIN"),
        ) {
            (None, None) => None,
            (Some(bind), Some(origin)) => {
                let origin = public_origin(&origin)?;
                if !loopback(&origin) {
                    return Err("Recovery browser origin must use a loopback IP".into());
                }
                let bind: SocketAddr = bind.parse()?;
                if !bind.ip().is_loopback()
                    && setting("SPOOL_ADMIN_RECOVERY_ALLOW_REMOTE_BIND").as_deref() != Some("1")
                {
                    return Err("A non-loopback recovery bind requires SPOOL_ADMIN_RECOVERY_ALLOW_REMOTE_BIND=1".into());
                }
                Some((bind, origin))
            }
            _ => {
                return Err(
                    "Specify both SPOOL_ADMIN_RECOVERY_BIND and SPOOL_ADMIN_RECOVERY_ORIGIN".into(),
                );
            }
        };
        let (assets, outbound) = assets_and_outbound()?;
        let oidc = match (
            setting("SPOOL_ADMIN_OIDC_ISSUER"),
            setting("SPOOL_ADMIN_OIDC_CLIENT_ID"),
            setting("SPOOL_ADMIN_OIDC_SECRET_FILE"),
        ) {
            (None, None, None) => None,
            (Some(issuer), Some(client_id), Some(secret_file)) => Some(Oidc::new(
                &origin,
                &issuer,
                client_id,
                Path::new(&secret_file),
                None,
            )?),
            _ => {
                return Err(
                    "Specify issuer, client ID and secret file for administrative OIDC".into(),
                );
            }
        };
        if oidc.is_none() && recovery.is_none() {
            return Err("Enable administrative OIDC or a private recovery listener".into());
        }
        Ok(Some(Self {
            origin,
            recovery,
            assets,
            oidc,
            outbound,
            idle: IDLE,
            absolute: ABSOLUTE,
            privileged_auth: PrivilegedAuthentication::from_env()?,
        }))
    }
}

fn assets_and_outbound() -> Result<(PathBuf, Vec<String>), Box<dyn std::error::Error + Send + Sync>>
{
    let assets = std::env::var("SPOOL_ADMIN_ASSETS")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("web/dist"));
    let outbound = std::env::var("SPOOL_ADMIN_OUTBOUND_ORIGINS")
        .unwrap_or_default()
        .split_whitespace()
        .map(|value| public_origin(value).map(|origin| origin.origin().ascii_serialization()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((assets, outbound))
}

fn loopback(url: &Url) -> bool {
    url.host_str()
        .and_then(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback())
}

fn public_origin(value: &str) -> Result<Url, Box<dyn std::error::Error + Send + Sync>> {
    let url = Url::parse(value)?;
    if !(safe_https(&url)
        || url.scheme() == "http"
            && loopback(&url)
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none())
        || url.path() != "/"
        || url.query().is_some()
    {
        return Err("Admin origin must be HTTPS or HTTP on a loopback IP, without a path".into());
    }
    Ok(url)
}

pub(super) struct Oidc {
    issuer: Url,
    issuer_name: String,
    client_id: String,
    client_secret: String,
    callback: Url,
    client: Client,
    metadata: OnceCell<Metadata>,
    assurance: Option<Assurance>,
}

const MULTI_FACTOR_ACR: &str = "http://schemas.openid.net/pape/policies/2007/06/multi-factor";

struct Assurance {
    max_age: Duration,
    acr: String,
}
struct Metadata {
    authorize: Url,
    token: Url,
    keys: JwksProvider,
}
#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}
#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}
#[derive(Deserialize)]
struct Claims {
    sub: String,
    nonce: String,
    aud: Audience,
    azp: Option<String>,
    iat: u64,
    auth_time: Option<u64>,
    acr: Option<String>,
    amr: Option<Vec<String>>,
}

impl Assurance {
    fn verified_time(&self, claims: &Claims, now: u64) -> Option<u64> {
        // Auth0 reports MFA via AMR. Never substitute generic MFA for a specific ACR.
        let matches = claims.acr.as_ref() == Some(&self.acr)
            || (self.acr == MULTI_FACTOR_ACR
                && claims
                    .amr
                    .as_ref()
                    .is_some_and(|methods| methods.iter().any(|method| method == "mfa")));
        claims.auth_time.filter(|&time| {
            matches && time <= claims.iat && now.saturating_sub(time) <= self.max_age.as_secs()
        })
    }
}

impl Oidc {
    fn new(
        origin: &Url,
        issuer_name: &str,
        client_id: String,
        secret_file: &Path,
        assurance: Option<Assurance>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if origin.scheme() != "https" {
            return Err("OIDC administration requires an HTTPS origin".into());
        }
        let issuer = Url::parse(issuer_name)?;
        if !safe_https(&issuer) || issuer.query().is_some() {
            return Err("Invalid administrative OIDC issuer".into());
        }
        let issuer_name = if assurance.is_some() {
            issuer_name.to_owned()
        } else {
            issuer.as_str().to_owned()
        };
        let mut file = std::fs::File::open(secret_file)?;
        let secret = crate::config::read_bounded(&mut file, 4096)?;
        let client_secret = secret.trim_end_matches(['\r', '\n']).to_owned();
        if client_secret.is_empty() || client_id.is_empty() || client_id.len() > 256 {
            return Err("Missing OIDC client credentials".into());
        }
        Ok(Self {
            issuer,
            issuer_name,
            client_id,
            client_secret,
            callback: origin.join("/admin/api/v1/session/callback")?,
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()?,
            metadata: OnceCell::new(),
            assurance,
        })
    }

    pub(super) fn issuer(&self) -> &str {
        &self.issuer_name
    }

    pub(super) fn has_recent_authentication(&self, identity: &Identity) -> bool {
        self.assurance.as_ref().is_none_or(|assurance| {
            identity.authenticated_at.is_some_and(|time| {
                let now = unix_now();
                time <= now.saturating_add(60)
                    && now.saturating_sub(time) <= assurance.max_age.as_secs()
            })
        })
    }

    async fn metadata(&self) -> Result<&Metadata, AdminError> {
        self.metadata
            .get_or_try_init(|| async {
                let discovery = format!(
                    "{}/.well-known/openid-configuration",
                    self.issuer.as_str().trim_end_matches('/')
                );
                let response = self
                    .client
                    .get(discovery)
                    .send()
                    .await
                    .map_err(|_| AdminError::Unavailable)?;
                let document: Discovery = decode_response(response).await?;
                let parse = |value: &str| {
                    Url::parse(value)
                        .ok()
                        .filter(|url| safe_https(url) && url.origin() == self.issuer.origin())
                        .ok_or(AdminError::Unavailable)
                };
                if document.issuer != self.issuer() {
                    return Err(AdminError::Unavailable);
                }
                let authorize = parse(&document.authorization_endpoint)?;
                let token = parse(&document.token_endpoint)?;
                let keys = JwksProvider::load(parse(&document.jwks_uri)?)
                    .await
                    .map_err(|_| AdminError::Unavailable)?;
                Ok(Metadata {
                    authorize,
                    token,
                    keys,
                })
            })
            .await
    }

    async fn exchange(&self, code: &str, flow: &Flow) -> Result<Identity, AdminError> {
        let metadata = self.metadata().await?;
        let response = self
            .client
            .post(metadata.token.clone())
            .form(&[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("redirect_uri", self.callback.as_str()),
                ("code_verifier", flow.verifier.as_str()),
            ])
            .send()
            .await
            .map_err(|_| AdminError::Unavailable)?;
        let response: TokenResponse = decode_response(response).await?;
        if response.id_token.len() > 16 * 1024 || !response.id_token.is_ascii() {
            return Err(AdminError::Unauthorized);
        }
        let header = decode_header(&response.id_token).map_err(|_| AdminError::Unauthorized)?;
        let kid = header
            .kid
            .filter(|kid| !kid.is_empty() && kid.len() <= 128)
            .ok_or(AdminError::Unauthorized)?;
        if header.alg != Algorithm::RS256
            || self.assurance.is_some()
                && header
                    .typ
                    .as_deref()
                    .is_some_and(|typ| !typ.eq_ignore_ascii_case("jwt"))
        {
            return Err(AdminError::Unauthorized);
        }
        let key = metadata
            .keys
            .key_for(&kid)
            .await
            .map_err(|error| match error {
                OAuth2Error::KeysUnavailable => AdminError::Unavailable,
                _ => AdminError::Unauthorized,
            })?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&[&self.client_id]);
        validation.set_issuer(&[self.issuer()]);
        validation.set_required_spec_claims(&["exp", "sub", "aud", "iss"]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        let claims = decode::<Claims>(&response.id_token, &key, &validation)
            .map_err(|_| AdminError::Unauthorized)?
            .claims;
        let audience = match &claims.aud {
            Audience::One(value) => std::slice::from_ref(value),
            Audience::Many(values) => values.as_slice(),
        };
        let now = unix_now();
        if claims.nonce != flow.nonce
            || claims.iat > now.saturating_add(60)
            || !valid_subject(&claims.sub)
            || !audience.contains(&self.client_id)
            || (audience.len() > 1 || claims.azp.is_some())
                && claims.azp.as_deref() != Some(&self.client_id)
        {
            return Err(AdminError::Unauthorized);
        }
        if self.assurance.is_some() && audience.len() != 1 {
            return Err(AdminError::Unauthorized);
        }
        let authenticated_at = self
            .assurance
            .as_ref()
            .and_then(|a| a.verified_time(&claims, now));
        if let Some(expected) = &flow.step_up {
            if expected.issuer != self.issuer() || expected.subject != claims.sub {
                return Err(AdminError::Unauthorized);
            }
            if !authenticated_at.is_some_and(|time| time.saturating_add(60) >= flow.started_at) {
                tracing::warn!(
                    has_auth_time = claims.auth_time.is_some(),
                    has_acr = claims.acr.is_some(),
                    has_amr = claims.amr.is_some(),
                    "Console confirmation lacks fresh authentication or required assurance"
                );
                return Err(AdminError::Reauthenticate);
            }
        }
        Ok(Identity {
            issuer: self.issuer().into(),
            subject: claims.sub,
            authenticated_at,
            local_generation: None,
        })
    }
}

pub(super) fn unix_now() -> u64 {
    crate::broker::now_ms().max(0) as u64 / 1000
}

async fn decode_response<T: serde::de::DeserializeOwned>(
    mut response: reqwest::Response,
) -> Result<T, AdminError> {
    if !response.status().is_success() {
        return Err(AdminError::Unauthorized);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| AdminError::Unavailable)?
    {
        if body.len() + chunk.len() > 128 * 1024 {
            return Err(AdminError::Unavailable);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| AdminError::Unavailable)
}

pub(super) fn valid_subject(subject: &str) -> bool {
    (1..=256).contains(&subject.len()) && !subject.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use axum::{
        Form, Json, Router,
        routing::{get, post},
    };
    use serde_json::json;

    use super::*;
    use crate::{
        broker::security::oauth2::tests::{JWKS, unix_now},
        test_support::TestServer,
    };

    #[tokio::test]
    async fn administration_oidc_flow_checks_pkce_state_and_signed_identity() {
        let expected = Arc::new(Mutex::new(HashMap::<String, String>::new()));
        let claims = expected.clone();
        let server = TestServer::start(Router::new().route("/keys", get(|| async { JWKS })).route(
            "/token",
            post(move |Form(body): Form<HashMap<String, String>>| {
                let claims = claims.clone();
                async move {
                    assert_eq!(body["grant_type"], "authorization_code");
                    assert_eq!(body["client_id"], "console");
                    assert_eq!(body["client_secret"], "synthetic-secret");
                    assert_eq!(
                        body["redirect_uri"],
                        "https://console.example/admin/api/v1/session/callback"
                    );
                    let claims = claims.lock().unwrap();
                    assert_eq!(
                        URL_SAFE_NO_PAD.encode(digest(&body["code_verifier"])),
                        claims["code_challenge"]
                    );
                    let nonce = if body["code"] == "wrong-nonce" {
                        "incorrect"
                    } else {
                        &claims["nonce"]
                    };
                    let now = unix_now();
                    let auth_time = if body["code"] == "expired-authentication" {
                        now - 301
                    } else {
                        now
                    };
                    let acr = if ["weak-acr", "ordinary-login"].contains(&body["code"].as_str()) {
                        "weak"
                    } else {
                        "strong"
                    };
                    let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
                    header.kid = Some("key-a".into());
                    if body["code"] == "access-token" {
                        header.typ = Some("at+jwt".into());
                    }
                    let mut claims = json!({
                        "iss":"https://issuer.example/","aud":"console","sub":"auth0|operator",
                        "iat":now,"exp":now+300,"nonce":nonce,"auth_time":auth_time,"acr":acr
                    });
                    if body["code"].starts_with("amr-") {
                        claims["acr"] = json!(null);
                        claims["amr"] = if body["code"] == "amr-password" {
                            json!(["pwd"])
                        } else {
                            json!(["pwd", "mfa"])
                        };
                        if body["code"] == "amr-no-time" {
                            claims["auth_time"] = json!(null);
                        }
                    }
                    let key = jsonwebtoken::EncodingKey::from_rsa_pem(include_bytes!(
                        "../security/oauth2/fixtures/key-a.pem",
                    ))
                    .unwrap();
                    Json(json!({"id_token":jsonwebtoken::encode(&header, &claims, &key).unwrap()}))
                }
            }),
        ))
        .await;
        let mut oidc = Oidc {
            issuer: Url::parse("https://issuer.example/").unwrap(),
            issuer_name: "https://issuer.example/".into(),
            client_id: "console".into(),
            client_secret: "synthetic-secret".into(),
            callback: Url::parse("https://console.example/admin/api/v1/session/callback").unwrap(),
            client: Client::new(),
            assurance: Some(Assurance {
                max_age: Duration::from_secs(300),
                acr: "strong".into(),
            }),
            metadata: OnceCell::new_with(Some(Metadata {
                authorize: server.endpoint.join("/authorize").unwrap(),
                token: server.endpoint.join("/token").unwrap(),
                keys: JwksProvider::load(server.endpoint.join("/keys").unwrap())
                    .await
                    .unwrap(),
            })),
        };
        let sessions = Sessions::default();
        for code in [
            "wrong-state",
            "cancelled",
            "wrong-nonce",
            "weak-acr",
            "expired-authentication",
            "access-token",
            "valid",
            "ordinary-login",
            "different-account",
            "amr-custom",
            "amr-password",
            "amr-no-time",
            "amr-valid",
            "amr-initial",
        ] {
            if code == "amr-password" {
                oidc.assurance.as_mut().unwrap().acr = MULTI_FACTOR_ACR.into();
            }
            let privileged = !matches!(code, "ordinary-login" | "amr-initial");
            let step_up = privileged.then(|| Identity {
                issuer: oidc.issuer().to_owned(),
                subject: if code == "different-account" {
                    "auth0|other"
                } else {
                    "auth0|operator"
                }
                .into(),
                authenticated_at: None,
                local_generation: None,
            });
            let (location, cookie) = sessions.start_oidc(&oidc, step_up).await.unwrap();
            let query = location
                .query_pairs()
                .into_owned()
                .collect::<HashMap<_, _>>();
            assert_eq!(query["scope"], "openid");
            if privileged {
                assert_eq!(query["max_age"], "0");
                assert_eq!(query["prompt"], "login");
                assert_eq!(query["acr_values"], oidc.assurance.as_ref().unwrap().acr);
            } else {
                assert!(!query.contains_key("prompt"));
                assert!(!query.contains_key("max_age"));
                assert!(!query.contains_key("acr_values"));
            }
            assert_eq!(query["code_challenge_method"], "S256");
            assert!(cookie.contains("HttpOnly") && cookie.contains("Secure"));
            let state = if code == "wrong-state" {
                "incorrect".into()
            } else {
                query["state"].clone()
            };
            *expected.lock().unwrap() = query;
            let mut headers = HeaderMap::new();
            headers.insert(
                header::COOKIE,
                cookie.split(';').next().unwrap().parse().unwrap(),
            );
            let callback = || Callback {
                code: (code != "cancelled").then(|| code.into()),
                state: Some(state.clone()),
            };
            let result = sessions.finish_oidc(&oidc, &headers, callback()).await;
            if matches!(
                code,
                "valid" | "ordinary-login" | "amr-valid" | "amr-initial"
            ) {
                let (identity, reauthenticated) = result.unwrap();
                assert_eq!(reauthenticated, privileged);
                assert_eq!(identity.issuer, "https://issuer.example/");
                assert_eq!(identity.subject, "auth0|operator");
                assert_eq!(
                    oidc.has_recent_authentication(&identity),
                    code != "ordinary-login"
                );
            } else if matches!(
                code,
                "amr-custom"
                    | "amr-password"
                    | "amr-no-time"
                    | "weak-acr"
                    | "expired-authentication"
            ) {
                assert!(matches!(result, Err(AdminError::Reauthenticate)));
            } else {
                assert!(matches!(result, Err(AdminError::Unauthorized)));
            }
            assert!(matches!(
                sessions.finish_oidc(&oidc, &headers, callback()).await,
                Err(AdminError::Unauthorized)
            ));
        }
        server.shutdown().await;
    }
}
