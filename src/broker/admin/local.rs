use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use argon2::{
    Argon2,
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

use super::{AdminError, Console, Identity, record, session::unix_now, with_cookie};
use crate::broker::store::{StoreError, actor::MessageStoreHandle, administration::Audit};

pub(super) const ISSUER: &str = "urn:spool:local";
const CODE_TTL: Duration = Duration::from_secs(600);
const ATTEMPT_WINDOW: Duration = Duration::from_secs(60);
const ATTEMPTS: usize = 12;
const CODE_REJECTED: &str = "This code is invalid or expired. Generate a new code with spoolctl.";
const WRONG_PASSWORD: &str = "The admin password was rejected.";

#[derive(Clone)]
pub(in crate::broker) struct LocalAdmin {
    inner: Arc<LocalState>,
}

struct LocalState {
    state: Mutex<Account>,
    hashing: Arc<Semaphore>,
}

struct Account {
    generation: i64,
    password_hash: Option<String>,
    code: Option<SetupCode>,
    saving: bool,
    attempts: Vec<Instant>,
}

struct SetupCode {
    digest: [u8; 32],
    created: Instant,
}

impl Account {
    fn accepts(&self, code: &[u8; 32]) -> bool {
        self.code.as_ref().is_some_and(|active| {
            active.created.elapsed() < CODE_TTL && bool::from(active.digest.ct_eq(code))
        })
    }

    fn admit(&mut self) -> Result<(), AdminError> {
        self.attempts
            .retain(|attempt| attempt.elapsed() < ATTEMPT_WINDOW);
        if self.attempts.len() >= ATTEMPTS {
            return Err(AdminError::Busy);
        }
        self.attempts.push(Instant::now());
        Ok(())
    }
}

impl LocalAdmin {
    pub(in crate::broker) async fn load(store: &MessageStoreHandle) -> Result<Self, StoreError> {
        let (generation, password_hash) = store
            .administer(|store| store.local_account().map(|account| (account, false)))
            .await?;
        Ok(Self {
            inner: Arc::new(LocalState {
                state: Mutex::new(Account {
                    generation,
                    password_hash,
                    code: None,
                    saving: false,
                    attempts: Vec::new(),
                }),
                hashing: Arc::new(Semaphore::new(2)),
            }),
        })
    }

    fn account(&self) -> Result<MutexGuard<'_, Account>, AdminError> {
        self.inner.state.lock().map_err(|_| AdminError::Unavailable)
    }

    pub(in crate::broker) fn issue_code(&self, reset: bool) -> Result<String, &'static str> {
        let mut state = self.account().map_err(|_| "Local admin is unavailable.")?;
        if state.saving {
            return Err("A password change is in progress. Try again shortly.");
        }
        if state.password_hash.is_some() != reset {
            return Err(if reset {
                "Run spoolctl setup-code to configure the first password."
            } else {
                "The admin password is already configured. Use spoolctl admin reset-password."
            });
        }
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| "Could not generate an admin code.")?;
        let code = URL_SAFE_NO_PAD.encode(bytes);
        state.code = Some(SetupCode {
            digest: Sha256::digest(code.as_bytes()).into(),
            created: Instant::now(),
        });
        Ok(code)
    }

    pub(super) fn setup_status(&self) -> (bool, bool) {
        self.account().map_or((false, false), |state| {
            let setup = state.password_hash.is_none();
            let reset = !setup
                && state
                    .code
                    .as_ref()
                    .is_some_and(|c| c.created.elapsed() < CODE_TTL);
            (setup, reset)
        })
    }

    pub(super) fn authorizes(&self, identity: &Identity) -> bool {
        identity.issuer == ISSUER
            && self.account().is_ok_and(|state| {
                identity.local_generation == Some(state.generation) && state.generation > 0
            })
    }

    async fn save(
        &self,
        store: &MessageStoreHandle,
        code: String,
        password: String,
    ) -> Result<Identity, AdminError> {
        if password.len() > 512 || !(15..=128).contains(&password.chars().count()) {
            return Err(AdminError::Invalid(
                "Use a password of 15 to 128 characters.",
            ));
        }
        let digest = Sha256::digest(code.as_bytes()).into();
        {
            let mut state = self.account()?;
            state.admit()?;
            if !state.accepts(&digest) {
                return Err(AdminError::Invalid(CODE_REJECTED));
            }
        }
        let hash = self
            .hash_work(move || {
                let mut bytes = [0; 16];
                getrandom::fill(&mut bytes).map_err(|_| AdminError::Unavailable)?;
                let salt = SaltString::encode_b64(&bytes).map_err(|_| AdminError::Unavailable)?;
                Argon2::default()
                    .hash_password(password.as_bytes(), &salt)
                    .map(|hash| hash.to_string())
                    .map_err(|_| AdminError::Unavailable)
            })
            .await?;

        let local = self.clone();
        store
            .administer(move |store| {
                let (generation, reset) = {
                    let mut state = match local.account() {
                        Ok(state) => state,
                        Err(error) => return Ok((Err(error), false)),
                    };
                    if !state.accepts(&digest) {
                        return Ok((Err(AdminError::Invalid(CODE_REJECTED)), false));
                    }
                    state.saving = true;
                    (state.generation, state.password_hash.is_some())
                };
                let result = store.save_local_password(
                    generation,
                    &hash,
                    &Audit {
                        actor: "local:admin".to_owned(),
                        action: if reset {
                            "admin.password.reset"
                        } else {
                            "admin.password.set"
                        },
                        target: "local admin".to_owned(),
                    },
                );
                let mut state = local.inner.state.lock().expect("local account state");
                state.saving = false;
                let next = result?;
                state.generation = next;
                state.password_hash = Some(hash);
                state.code = None;
                Ok((Ok(identity(next)), false))
            })
            .await?
    }

    async fn authenticate(&self, password: String) -> Result<Identity, AdminError> {
        if password.len() > 512 {
            return Err(AdminError::Unauthorized);
        }
        let (generation, hash) = {
            let mut state = self.account()?;
            state.admit()?;
            (
                state.generation,
                state
                    .password_hash
                    .clone()
                    .ok_or(AdminError::Unauthorized)?,
            )
        };
        let valid = self
            .hash_work(move || {
                let hash = PasswordHash::new(&hash).map_err(|_| AdminError::Unavailable)?;
                Ok(Argon2::default()
                    .verify_password(password.as_bytes(), &hash)
                    .is_ok())
            })
            .await?;
        let identity = identity(generation);
        if valid && self.authorizes(&identity) {
            Ok(identity)
        } else {
            Err(AdminError::Unauthorized)
        }
    }

    async fn hash_work<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, AdminError> + Send + 'static,
    ) -> Result<T, AdminError> {
        let permit = self
            .inner
            .hashing
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdminError::Busy)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work()
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
    }
}

fn identity(generation: i64) -> Identity {
    Identity {
        issuer: ISSUER.to_owned(),
        subject: "admin".to_owned(),
        authenticated_at: Some(unix_now()),
        local_generation: Some(generation),
    }
}

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/session/local/setup", post(setup))
        .route("/session/local/login", post(login))
        .route("/session/local/reauthenticate", post(reauthenticate))
        .layer(DefaultBodyLimit::max(2048))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Setup {
    code: String,
    password: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    password: String,
}

async fn setup(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Setup>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let local = state.shared.local.as_ref().ok_or(AdminError::Missing)?;
    let identity = local
        .save(&state.shared.store, input.code, input.password)
        .await?;
    sign_in(&state, &headers, identity)
}

async fn login(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let local = state.shared.local.as_ref().ok_or(AdminError::Missing)?;
    match local.authenticate(input.password).await {
        Ok(identity) => {
            record(&state, &identity, "login", "local".to_owned()).await?;
            sign_in(&state, &headers, identity)
        }
        Err(AdminError::Unauthorized) => Ok((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"code": "unauthorized", "message": WRONG_PASSWORD})),
        )
            .into_response()),
        Err(error) => Err(error),
    }
}

async fn reauthenticate(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, AdminError> {
    state.identify(&headers, true, true)?;
    login(State(state), headers, Json(input)).await
}

fn sign_in(
    state: &Console,
    headers: &HeaderMap,
    identity: Identity,
) -> Result<Response, AdminError> {
    let policy = state
        .shared
        .target
        .as_ref()
        .map(|access| access.snapshot().revision);
    let cookie = state.shared.sessions.replace_session(
        identity,
        false,
        state.origin().scheme() == "https",
        policy,
        headers,
    )?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::store::actor::start_local_message_store;

    #[tokio::test]
    async fn local_setup_codes_expire_and_only_one_redemption_commits() {
        let directory = tempfile::tempdir().unwrap();
        let (store, worker) = start_local_message_store(directory.path().join("spool.db"))
            .await
            .unwrap();
        let local = LocalAdmin::load(&store).await.unwrap();
        let mut password_bytes = [0; 24];
        getrandom::fill(&mut password_bytes).unwrap();
        let password = URL_SAFE_NO_PAD.encode(password_bytes);

        let expired = local.issue_code(false).unwrap();
        local.account().unwrap().code.as_mut().unwrap().created -= CODE_TTL;
        assert!(matches!(
            local.save(&store, expired, password.clone()).await,
            Err(AdminError::Invalid(CODE_REJECTED))
        ));

        let replaced = local.issue_code(false).unwrap();
        let current = local.issue_code(false).unwrap();
        assert!(matches!(
            local.save(&store, replaced, password.clone()).await,
            Err(AdminError::Invalid(CODE_REJECTED))
        ));

        let (first, second) = tokio::join!(
            local.save(&store, current.clone(), password.clone()),
            local.save(&store, current, password.clone())
        );
        let identity = match (first, second) {
            (Ok(identity), Err(AdminError::Invalid(CODE_REJECTED)))
            | (Err(AdminError::Invalid(CODE_REJECTED)), Ok(identity)) => identity,
            _ => panic!("exactly one redemption must succeed"),
        };
        assert_eq!(identity.local_generation, Some(1));

        let (generation, stored_hash) = store
            .administer(|store| store.local_account().map(|account| (account, false)))
            .await
            .unwrap();
        assert_eq!(generation, 1);
        let stored_hash = stored_hash.unwrap();
        assert!(stored_hash.starts_with("$argon2id$"));
        assert!(!stored_hash.contains(&password));
        assert!(local.issue_code(false).is_err());
        assert_eq!(local.setup_status(), (false, false));
        drop(store);
        worker.join().await.unwrap();
    }
}
