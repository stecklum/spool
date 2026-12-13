use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use argon2::{
    Argon2,
    password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

use crate::broker::store::{StoreError, actor::MessageStoreHandle};

#[derive(Debug)]
pub(in crate::broker) enum LocalError {
    Busy,
    Invalid(&'static str),
    Unauthorized,
    Unavailable,
    Storage(StoreError),
}

const CODE_TTL: Duration = Duration::from_secs(600);
const ATTEMPT_WINDOW: Duration = Duration::from_secs(60);
const ATTEMPTS: usize = 12;
const CODE_REJECTED: &str = "This code is invalid or expired. Generate a new code with spoolctl.";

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

    fn admit(&mut self) -> Result<(), LocalError> {
        self.attempts
            .retain(|attempt| attempt.elapsed() < ATTEMPT_WINDOW);
        if self.attempts.len() >= ATTEMPTS {
            return Err(LocalError::Busy);
        }
        self.attempts.push(Instant::now());
        Ok(())
    }
}

impl LocalAdmin {
    pub(in crate::broker) async fn load(store: &MessageStoreHandle) -> Result<Self, StoreError> {
        let (generation, password_hash) = store.local_account().await?;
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

    fn account(&self) -> Result<MutexGuard<'_, Account>, LocalError> {
        self.inner.state.lock().map_err(|_| LocalError::Unavailable)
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

    pub(in crate::broker) fn setup_status(&self) -> (bool, bool) {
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

    pub(in crate::broker) fn authorizes(&self, generation: Option<i64>) -> bool {
        self.account()
            .is_ok_and(|state| generation == Some(state.generation) && state.generation > 0)
    }

    // Only the serialized store worker redeems a code. Keep the account lock
    // short, then update the in-memory generation before admitting another job.
    pub(in crate::broker) fn redeem(
        &self,
        digest: [u8; 32],
        hash: String,
        save: impl FnOnce(i64, &str, bool) -> Result<i64, StoreError>,
    ) -> Result<Option<i64>, StoreError> {
        let (generation, reset) = {
            let mut state = self.inner.state.lock().expect("local account state");
            if !state.accepts(&digest) || state.saving {
                return Ok(None);
            }
            state.saving = true;
            (state.generation, state.password_hash.is_some())
        };
        let result = save(generation, &hash, reset);
        let mut state = self.inner.state.lock().expect("local account state");
        state.saving = false;
        let next = result?;
        state.generation = next;
        state.password_hash = Some(hash);
        state.code = None;
        Ok(Some(next))
    }

    pub(in crate::broker) async fn save(
        &self,
        store: &MessageStoreHandle,
        code: String,
        password: String,
    ) -> Result<i64, LocalError> {
        if password.len() > 512 || !(15..=128).contains(&password.chars().count()) {
            return Err(LocalError::Invalid(
                "Use a password of 15 to 128 characters.",
            ));
        }
        let digest = Sha256::digest(code.as_bytes()).into();
        {
            let mut state = self.account()?;
            state.admit()?;
            if !state.accepts(&digest) {
                return Err(LocalError::Invalid(CODE_REJECTED));
            }
        }
        let hash = self
            .hash_work(move || {
                Argon2::default()
                    .hash_password(password.as_bytes())
                    .map(|hash| hash.to_string())
                    .map_err(|_| LocalError::Unavailable)
            })
            .await?;

        store
            .redeem_password_code(self.clone(), digest, hash)
            .await
            .map_err(LocalError::Storage)?
            .ok_or(LocalError::Invalid(CODE_REJECTED))
    }

    pub(in crate::broker) async fn authenticate(
        &self,
        password: String,
    ) -> Result<i64, LocalError> {
        if password.len() > 512 {
            return Err(LocalError::Unauthorized);
        }
        let (generation, hash) = {
            let mut state = self.account()?;
            state.admit()?;
            (
                state.generation,
                state
                    .password_hash
                    .clone()
                    .ok_or(LocalError::Unauthorized)?,
            )
        };
        let valid = self
            .hash_work(move || {
                let hash = PasswordHash::new(&hash).map_err(|_| LocalError::Unavailable)?;
                Ok(Argon2::default()
                    .verify_password(password.as_bytes(), &hash)
                    .is_ok())
            })
            .await?;
        if valid && self.authorizes(Some(generation)) {
            Ok(generation)
        } else {
            Err(LocalError::Unauthorized)
        }
    }

    async fn hash_work<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, LocalError> + Send + 'static,
    ) -> Result<T, LocalError> {
        let permit = self
            .inner
            .hashing
            .clone()
            .try_acquire_owned()
            .map_err(|_| LocalError::Busy)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work()
        })
        .await
        .map_err(|_| LocalError::Unavailable)?
    }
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
            Err(LocalError::Invalid(CODE_REJECTED))
        ));

        let replaced = local.issue_code(false).unwrap();
        let current = local.issue_code(false).unwrap();
        assert!(matches!(
            local.save(&store, replaced, password.clone()).await,
            Err(LocalError::Invalid(CODE_REJECTED))
        ));

        let (first, second) = tokio::join!(
            local.save(&store, current.clone(), password.clone()),
            local.save(&store, current, password.clone())
        );
        let identity = match (first, second) {
            (Ok(identity), Err(LocalError::Invalid(CODE_REJECTED)))
            | (Err(LocalError::Invalid(CODE_REJECTED)), Ok(identity)) => identity,
            _ => panic!("exactly one redemption must succeed"),
        };
        assert_eq!(identity, 1);

        let (generation, stored_hash) = store.local_account().await.unwrap();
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
