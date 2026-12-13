use super::session::{Role, Sessions, Settings};
use crate::broker::access::Access;
use crate::broker::access::local::LocalAdmin;
use crate::broker::configuration::Configuration;
use crate::broker::health::Health;
use crate::broker::operations::Statistics;
use crate::broker::store::actor::MessageStoreHandle;
use crate::broker::store::inspect::Reader;
use crate::broker::telemetry;
use crate::config::ApiToken;
use serde::Serialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

type Roles = RwLock<HashMap<(String, String), Role>>;
#[derive(Clone)]
pub(in crate::broker) struct Console {
    pub(super) shared: Arc<Shared>,
    pub(super) recovery: bool,
    pub(super) statistics: Statistics,
}

pub(super) struct Shared {
    pub(super) settings: Settings,
    pub(super) sessions: Sessions,
    pub(super) roles: Roles,
    pub(super) role_updates: tokio::sync::Mutex<()>,
    pub(super) store: MessageStoreHandle,
    pub(super) reader: Reader,
    pub(super) config: Configuration,
    pub(super) bootstrap: Option<ApiToken>,
    pub(super) target: Option<Access>,
    pub(super) local: Option<LocalAdmin>,
    pub(super) telemetry: telemetry::Telemetry,
    pub(super) health: Health,
    pub(super) shutdown: CancellationToken,
    pub(super) requests: Arc<Semaphore>,
    pub(super) streams: Arc<Semaphore>,
    pub(super) deployment: Deployment,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct Deployment {
    pub(in crate::broker) bind_address: String,
    pub(in crate::broker) database: PathBuf,
    pub(in crate::broker) telemetry: telemetry::RuntimeTelemetry,
    pub(in crate::broker) version: &'static str,
    pub(in crate::broker) amqp_enabled: bool,
}

impl Console {
    pub(in crate::broker) async fn new(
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
            None,
            health,
            shutdown,
            deployment,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::broker) async fn new_target(
        settings: Settings,
        store: MessageStoreHandle,
        config: Configuration,
        policy: Access,
        local: Option<LocalAdmin>,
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
            local,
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
        local: Option<LocalAdmin>,
        health: Health,
        shutdown: CancellationToken,
        deployment: Deployment,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let reader = Reader::new(deployment.database.clone());
        let roles = reader
            .roles()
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
        let telemetry = telemetry::Telemetry::new(
            &deployment.database,
            reader.clone(),
            deployment.telemetry.signals.clone(),
        );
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
                local,
                telemetry,
                health,
                shutdown,
                requests: Arc::new(Semaphore::new(32)),
                streams: Arc::new(Semaphore::new(16)),
                deployment,
            }),
        })
    }

    pub(in crate::broker) fn with_statistics(mut self, statistics: Statistics) -> Self {
        self.statistics = statistics;
        self
    }

    pub(in crate::broker) fn recovery_address(&self) -> Option<std::net::SocketAddr> {
        self.shared
            .settings
            .recovery
            .as_ref()
            .map(|(address, _)| *address)
    }

    pub(in crate::broker) fn for_recovery(mut self) -> Self {
        self.recovery = true;
        self
    }

    pub(in crate::broker) async fn sample(self) {
        self.shared
            .telemetry
            .clone()
            .run(self.shared.config.subscribe(), self.shared.shutdown.clone())
            .await;
    }
}
