use std::{
    collections::HashSet, error::Error, future::Future, io, ops::ControlFlow, path::PathBuf,
    sync::Arc,
};

use opentelemetry::metrics::ObservableGauge;
use tokio::{
    net::TcpListener,
    sync::watch,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use super::telemetry::RuntimeTelemetry;
use crate::config::{BrokerConfig, startup::Profile};

use super::{
    admin::{AdminSettings, Console, Deployment},
    api,
    configuration::{self, Active, Configuration, Document},
    health::Health,
    operations::Statistics,
    security::oauth2::OAuth2Verifier,
    store::{
        StoreError,
        actor::{MessageStoreHandle, start_message_store},
    },
    webhook::{WebhookAdapter, WebhookBinding, WebhookSettings},
};

type ComponentError = Box<dyn Error + Send + Sync>;
type ComponentResult = (&'static str, Result<(), ComponentError>);

pub(crate) async fn run_broker(
    profile: Profile,
    telemetry: RuntimeTelemetry,
) -> Result<(), ComponentError> {
    match profile {
        Profile::Container => return run_local_default(telemetry).await,
        Profile::Managed(auth) => return run_target_deployment(*auth, telemetry).await,
        Profile::Configured => {}
    }
    let admin = AdminSettings::from_env()?;
    let database =
        PathBuf::from(std::env::var("SPOOL_BROKER_DB").unwrap_or_else(|_| "spool.db".into()));
    let persisted = configuration::stored(&database)?;
    let config = BrokerConfig::from_env(admin.is_some() || persisted.is_some())?;
    let signal = shutdown_signal()?;
    let listener = TcpListener::bind(config.bind_addr).await?;
    run_until_shutdown(signal, |shutdown| {
        run_configured(listener, config, shutdown, admin, persisted, telemetry)
    })
    .await
}

#[cfg(unix)]
async fn run_local_default(telemetry: RuntimeTelemetry) -> Result<(), ComponentError> {
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
    };

    use tokio::net::UnixStream;

    let network = crate::config::TargetNetwork::from_profile(true)?;
    let socket = super::control::default_socket(&std::path::absolute(&network.database_path)?);
    let parent = socket.parent().expect("default socket has a directory");
    match fs::DirBuilder::new().mode(0o700).create(parent) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let directory = fs::symlink_metadata(parent)?;
    if !directory.is_dir() || directory.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::other("local control directory must be private (mode 0700)").into());
    }
    let (peer, _other) = UnixStream::pair()?;
    let auth = Arc::new(super::access::AccessConfig::local(
        socket,
        peer.peer_cred()?.uid(),
    )?);
    run_until_shutdown(shutdown_signal()?, |shutdown| {
        run_target(
            network,
            auth,
            shutdown,
            TargetOptions {
                local_defaults: true,
                telemetry,
            },
        )
    })
    .await
}

#[cfg(not(unix))]
async fn run_local_default(_telemetry: RuntimeTelemetry) -> Result<(), ComponentError> {
    Err(io::Error::other("container defaults require Unix control socket support").into())
}

#[cfg(not(unix))]
async fn run_target_deployment(
    _auth: super::access::AccessConfig,
    _telemetry: RuntimeTelemetry,
) -> Result<(), ComponentError> {
    Err(io::Error::other("SPOOL_AUTH_CONFIG requires Unix control socket support").into())
}

#[cfg(unix)]
async fn run_target_deployment(
    auth: super::access::AccessConfig,
    telemetry: RuntimeTelemetry,
) -> Result<(), ComponentError> {
    use crate::config::TargetNetwork;

    let auth = Arc::new(auth);
    let network = TargetNetwork::from_env()?;
    if let Some(management) = &auth.management {
        network.validate_listener(management.bind_addr)?;
    }
    if let Some(amqp) = &auth.amqp {
        network.validate_listener(amqp.bind_addr)?;
    }
    run_until_shutdown(shutdown_signal()?, |shutdown| {
        run_target(
            network,
            auth,
            shutdown,
            TargetOptions {
                local_defaults: false,
                telemetry,
            },
        )
    })
    .await
}

async fn run_until_shutdown<F>(
    signal: impl Future<Output = io::Result<()>>,
    start: impl FnOnce(CancellationToken) -> F,
) -> Result<(), ComponentError>
where
    F: Future<Output = Result<(), ComponentError>>,
{
    let shutdown = CancellationToken::new();
    let runtime = start(shutdown.clone());
    tokio::pin!(runtime);
    tokio::select! {
        biased;
        signal = signal => {
            shutdown.cancel();
            let result = runtime.await;
            signal?;
            result
        }
        result = &mut runtime => result,
    }
}

#[cfg(unix)]
struct TargetOptions {
    local_defaults: bool,
    telemetry: RuntimeTelemetry,
}

#[cfg(unix)]
async fn run_target(
    network: crate::config::TargetNetwork,
    auth: Arc<super::access::AccessConfig>,
    shutdown: CancellationToken,
    options: TargetOptions,
) -> Result<(), ComponentError> {
    // The control socket lock serializes startup for the same installation.
    let control =
        super::control::Listener::bind(&auth.control.socket, &auth.control.allowed_uids).await?;
    let persisted = configuration::stored(&network.database_path)?;
    with_message_store(
        network.database_path.clone(),
        options.local_defaults,
        |store| serve_target(network, auth, store, shutdown, persisted, control, options),
    )
    .await
}

#[cfg(unix)]
async fn serve_target(
    network: crate::config::TargetNetwork,
    auth: Arc<super::access::AccessConfig>,
    store: MessageStoreHandle,
    shutdown: CancellationToken,
    persisted: Option<(i64, Document)>,
    control: super::control::Listener,
    options: TargetOptions,
) -> Result<(), ComponentError> {
    use super::{access::Access, access::local::LocalAdmin};

    let TargetOptions {
        local_defaults,
        telemetry,
    } = options;
    let access = Access::start(store.clone(), auth.clone()).await?;
    if access.snapshot().revision == 0 {
        tracing::info!("Broker is waiting for its first access policy");
    }
    let local = if local_defaults {
        Some(LocalAdmin::load(&store).await?)
    } else {
        None
    };
    let management = if local_defaults {
        Some((AdminSettings::for_local()?, "0.0.0.0:3001".parse()?))
    } else {
        auth.management
            .as_ref()
            .map(|management| {
                AdminSettings::for_target(&management.origin, &management.oidc)
                    .map(|settings| (settings, management.bind_addr))
            })
            .transpose()?
    };
    let outbound = management
        .as_ref()
        .map(|(settings, _)| settings.outbound.clone())
        .unwrap_or_else(|| {
            std::env::var("SPOOL_ADMIN_OUTBOUND_ORIGINS")
                .unwrap_or_default()
                .split_ascii_whitespace()
                .map(str::to_owned)
                .collect()
        });
    let configuration = Configuration::start_target(persisted, store.clone(), outbound).await?;

    let data_listener = TcpListener::bind(network.bind_addr).await?;
    let health = Health::with_policy(access.subscribe());
    let statistics = Statistics::enabled();
    statistics.set_enabled(configuration.current().monitoring.is_some());
    let mut tasks = RuntimeTasks::new(&store, &health, &statistics, shutdown.clone());
    let authentication =
        super::access::authentication::DataAccess::new(access.clone(), &auth.data)?;
    let data_router = api::target::data(
        store.clone(),
        authentication.clone(),
        health.clone(),
        shutdown.clone(),
    );
    let management = match management {
        Some((settings, bind_addr)) => {
            let listener = TcpListener::bind(bind_addr).await?;
            let console = Console::new_target(
                settings,
                store.clone(),
                configuration.clone(),
                access.clone(),
                local.clone(),
                health.clone(),
                shutdown.clone(),
                Deployment {
                    bind_address: listener.local_addr()?.to_string(),
                    database: network.database_path.clone(),
                    telemetry,
                    version: env!("CARGO_PKG_VERSION"),
                    amqp_enabled: auth.amqp_enabled(),
                },
            )
            .await?
            .with_statistics(statistics.clone());
            let mut router = console.clone().router();
            if let Some(management) = &auth.management {
                router = api::target::management(
                    store.clone(),
                    access.clone(),
                    &management.oauth2,
                    health.clone(),
                    shutdown.clone(),
                )?
                .merge(router);
            }
            Some((listener, router, console))
        }
        _ => None,
    };

    #[cfg(feature = "amqp")]
    let data_router = if auth.amqp_enabled() {
        let (amqp, routes) = super::amqp::Listener::bind(&auth, authentication)?;
        let access = access.clone();
        let store = store.clone();
        let stop = shutdown.clone();
        tasks.spawn("AMQP listener", async move {
            amqp.serve(access, store, stop).await.map_err(Into::into)
        });
        data_router.merge(routes)
    } else {
        data_router
    };
    tasks.start_background_monitors(store.clone(), health);
    tasks.start_managed_services(
        statistics,
        network.database_path,
        store.clone(),
        &configuration,
        true,
    );

    let stop = shutdown.clone();
    let max_key_ttl = auth
        .data
        .api_keys
        .enabled
        .then_some(auth.data.api_keys.max_ttl);
    tasks.spawn("local control", async move {
        control
            .serve(store, access, max_key_ttl, local, stop)
            .await
            .map_err(ComponentError::from)
    });

    tracing::info!(
        component = "data listener",
        bind_addr = ?data_listener.local_addr().ok(),
        "broker listening"
    );
    tasks.serve_http("data listener", data_listener, data_router);
    if let Some((listener, router, console)) = management {
        tasks.start_console_telemetry(console);
        tracing::info!(
            component = "management listener",
            bind_addr = ?listener.local_addr().ok(),
            "broker listening"
        );
        tasks.serve_http("management listener", listener, router);
    }
    tasks.run().await
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        let delivered = tokio::select! {
            delivered = interrupt.recv() => delivered,
            delivered = terminate.recv() => delivered,
        };
        delivered.ok_or_else(|| io::Error::other("broker shutdown signal stream closed"))
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}

#[cfg(test)]
pub(crate) async fn run_broker_on(
    listener: TcpListener,
    config: BrokerConfig,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    run_configured(
        listener,
        config,
        shutdown,
        None,
        None,
        RuntimeTelemetry::default(),
    )
    .await
}

async fn run_configured(
    listener: TcpListener,
    config: BrokerConfig,
    shutdown: CancellationToken,
    settings: Option<AdminSettings>,
    persisted: Option<(i64, Document)>,
    telemetry: RuntimeTelemetry,
) -> Result<(), ComponentError> {
    config.validate_listener(listener.local_addr()?)?;
    with_message_store(config.database_path.clone(), false, |store| {
        serve_broker(
            listener, store, config, shutdown, settings, persisted, telemetry,
        )
    })
    .await
}

async fn with_message_store<F>(
    database: PathBuf,
    local_defaults: bool,
    serve: impl FnOnce(MessageStoreHandle) -> F,
) -> Result<(), ComponentError>
where
    F: Future<Output = Result<(), ComponentError>>,
{
    let (store, worker) = if local_defaults {
        super::store::actor::start_local_message_store(database).await?
    } else {
        start_message_store(database).await?
    };
    let result = serve(store).await;
    let joined = worker.join().await.map_err(ComponentError::from);
    result.and(joined)
}

async fn serve_broker(
    listener: TcpListener,
    store: MessageStoreHandle,
    config: BrokerConfig,
    shutdown: CancellationToken,
    settings: Option<AdminSettings>,
    persisted: Option<(i64, Document)>,
    telemetry: RuntimeTelemetry,
) -> Result<(), ComponentError> {
    let configured = if settings.is_some() || persisted.is_some() {
        let outbound = settings
            .as_ref()
            .map(|settings| settings.outbound.clone())
            .unwrap_or_default();
        Some(Configuration::start(persisted, store.clone(), outbound).await?)
    } else {
        None
    };
    let BrokerConfig {
        database_path,
        api_token,
        webhook,
        oauth2,
        authorization,
        monitoring,
        ..
    } = config;
    if let Some(targets) = &monitoring {
        for target in targets {
            store
                .require_delivery_target(target.namespace.clone(), target.target.clone())
                .await?;
        }
    }
    {
        let namespaces = authorization
            .iter()
            .flat_map(|policy| policy.namespaces())
            .chain(oauth2.iter().flat_map(|config| config.namespaces()));
        let mut checked = HashSet::new();
        for namespace in namespaces {
            if checked.insert(namespace) {
                store.get_namespace(namespace.clone()).await?;
            }
        }
    }
    let oauth2 = match oauth2 {
        Some(config) => Some(Arc::new(OAuth2Verifier::load(config).await?)),
        None => None,
    };
    let adapter = match webhook {
        Some(binding) => Some(prepare_webhook(&store, binding).await?),
        None => None,
    };
    let health = Health::default();
    let statistics = if monitoring.is_some() || configured.is_some() {
        Statistics::enabled()
    } else {
        Statistics::default()
    };
    if let Some(settings) = &configured {
        statistics.set_enabled(settings.current().monitoring.is_some());
    }
    let mut tasks = RuntimeTasks::new(&store, &health, &statistics, shutdown.clone());
    let mut router = if let Some(settings) = &configured {
        api::with_managed_access(
            store.clone(),
            api_token.clone(),
            shutdown.clone(),
            health.clone(),
            statistics.clone(),
            settings.subscribe(),
        )
    } else {
        api::router(
            store.clone(),
            api_token.clone(),
            shutdown.clone(),
            oauth2,
            authorization.unwrap_or_default(),
            health.clone(),
            statistics.clone(),
        )
    };
    let console = match settings {
        Some(settings) => Some(
            Console::new(
                settings,
                store.clone(),
                configured.as_ref().expect("managed settings").clone(),
                api_token,
                health.clone(),
                shutdown.clone(),
                Deployment {
                    bind_address: listener.local_addr()?.to_string(),
                    database: database_path.clone(),
                    telemetry,
                    version: env!("CARGO_PKG_VERSION"),
                    amqp_enabled: false,
                },
            )
            .await?
            .with_statistics(statistics.clone()),
        ),
        None => None,
    };
    let recovery_listener =
        if let Some(address) = console.as_ref().and_then(Console::recovery_address) {
            Some(TcpListener::bind(address).await?)
        } else {
            None
        };
    if let Some(console) = &console {
        router = router.merge(console.clone().router());
    }
    tracing::info!(
        bind_addr = %listener.local_addr()?,
        version = env!("CARGO_PKG_VERSION"),
        "broker listening"
    );

    if let Some(settings) = configured {
        tasks.start_managed_services(
            statistics.clone(),
            database_path.clone(),
            store.clone(),
            &settings,
            false,
        );
    }
    if let Some(console) = console {
        tasks.start_console_telemetry(console.clone());
        if let Some(listener) = recovery_listener {
            tasks.serve_http(
                "console recovery listener",
                listener,
                console.for_recovery().router(),
            );
        }
    }
    if let Some(targets) = monitoring {
        let stop = shutdown.clone();
        tasks.spawn("statistics sampler", async move {
            statistics
                .run(database_path, targets, stop)
                .await
                .map_err(Into::into)
        });
    }
    tasks.start_background_monitors(store, health);
    tasks.serve_http("HTTP server", listener, router);
    if let Some(adapter) = adapter {
        tasks.spawn("webhook adapter", async move {
            adapter.run(shutdown).await.map_err(Into::into)
        });
    }
    tasks.run().await
}

pub(super) async fn retention_worker(store: MessageStoreHandle, shutdown: CancellationToken) {
    use std::{sync::atomic::Ordering, time::Duration};
    let enabled = store.retention_enabled.clone();
    let _gauge = super::metrics::meter()
        .u64_observable_gauge("spool.broker.retention.enabled_namespaces")
        .with_callback(move |observer| observer.observe(enabled.load(Ordering::Relaxed), &[]))
        .build();
    let mut seconds = 1;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(seconds)) => {}
        }
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            result = store.retention_tick() => {
                // Namespace failures have their own durable retry deadline. Only
                // back off globally when even scheduling or recording one fails.
                // Skipped ticks give no evidence of recovery.
                let Some(result) = result else { continue };
                if result.is_err() {
                    tracing::warn!("broker retention scheduler failed");
                    seconds = (seconds * 2).min(300);
                } else {
                    if seconds > 1 { tracing::info!("broker retention scheduler recovered"); }
                    seconds = 1;
                }
            }
        }
    }
}

struct RuntimeTasks {
    components: JoinSet<ComponentResult>,
    shutdown: CancellationToken,
    _channel_gauge: ObservableGauge<u64>,
    _ready_gauge: ObservableGauge<u64>,
    _statistics_gauges: (
        ObservableGauge<u64>,
        ObservableGauge<u64>,
        [ObservableGauge<f64>; 2],
    ),
}

impl RuntimeTasks {
    fn new(
        store: &MessageStoreHandle,
        health: &Health,
        statistics: &Statistics,
        shutdown: CancellationToken,
    ) -> Self {
        let meter = super::metrics::meter();
        Self {
            components: JoinSet::new(),
            _channel_gauge: store.observe_channel(&meter),
            _ready_gauge: health.observe(&meter, shutdown.clone()),
            _statistics_gauges: statistics.observe(&meter),
            shutdown,
        }
    }

    fn spawn(
        &mut self,
        name: &'static str,
        task: impl Future<Output = Result<(), ComponentError>> + Send + 'static,
    ) {
        self.components.spawn(async move { (name, task.await) });
    }

    fn start_background_monitors(&mut self, store: MessageStoreHandle, health: Health) {
        let retention = store.clone();
        let stop = self.shutdown.clone();
        self.spawn("automatic retention", async move {
            retention_worker(retention, stop).await;
            Ok(())
        });
        let stop = self.shutdown.clone();
        self.spawn("health monitor", async move {
            health.monitor(store, stop).await;
            Ok(())
        });
    }

    fn start_managed_services(
        &mut self,
        statistics: Statistics,
        database: PathBuf,
        store: MessageStoreHandle,
        configuration: &Configuration,
        scoped_webhook: bool,
    ) {
        let active = configuration.subscribe();
        let stop = self.shutdown.clone();
        self.spawn(
            "statistics sampler",
            run_managed_statistics(statistics, database, active, stop),
        );

        let active = configuration.subscribe();
        let stop = self.shutdown.clone();
        self.spawn(
            "webhook adapter",
            run_managed_webhook(store, active, stop, scoped_webhook),
        );
    }

    fn start_console_telemetry(&mut self, console: Console) {
        self.spawn("console telemetry", async move {
            console.sample().await;
            Ok(())
        });
    }

    fn serve_http(&mut self, name: &'static str, listener: TcpListener, router: axum::Router) {
        let stop = self.shutdown.clone();
        self.spawn(name, async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
            .map_err(Into::into)
        });
    }

    async fn run(mut self) -> Result<(), ComponentError> {
        let mut first_error = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => None,
            result = self.components.join_next() => result.and_then(|result| component_error(result, !self.shutdown.is_cancelled())),
        };
        let reason = if first_error.is_some() {
            "component_failure"
        } else {
            "shutdown_requested"
        };
        tracing::info!(reason, "Broker shutdown started");
        self.shutdown.cancel();
        while let Some(result) = self.components.join_next().await {
            let failure = component_error(result, false);
            first_error = first_error.or(failure);
        }
        first_error.map_or(Ok(()), Err)
    }
}

async fn run_managed_statistics(
    statistics: Statistics,
    path: PathBuf,
    mut active: watch::Receiver<Arc<Active>>,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    while !shutdown.is_cancelled() {
        let targets = active.borrow_and_update().monitoring.clone();
        statistics.set_enabled(targets.is_some());
        if let Some(targets) = targets {
            let change = wait_change(&mut active, &shutdown, |settings| {
                settings.monitoring.as_ref() != Some(&targets)
            });
            let exit = run_managed_instance(&shutdown, change, |stop| {
                statistics.clone().run(path.clone(), targets.clone(), stop)
            })
            .await?;
            if exit.is_break() {
                break;
            }
        } else {
            wait_change(&mut active, &shutdown, |settings| {
                settings.monitoring.is_some()
            })
            .await;
        }
    }
    Ok(())
}

async fn run_managed_webhook(
    store: MessageStoreHandle,
    mut active: watch::Receiver<Arc<Active>>,
    shutdown: CancellationToken,
    scoped: bool,
) -> Result<(), ComponentError> {
    while !shutdown.is_cancelled() {
        let binding = active.borrow_and_update().webhook.clone();
        if let Some(binding) = binding {
            let adapter = if scoped {
                WebhookAdapter::new_scoped(
                    store.clone(),
                    binding.clone(),
                    WebhookSettings::default(),
                )?
            } else {
                prepare_webhook(&store, binding.clone()).await?
            };
            let change = wait_change(&mut active, &shutdown, |settings| {
                settings.webhook.as_ref().is_none_or(|next| {
                    next.namespace() != binding.namespace()
                        || next.target() != binding.target()
                        || next.endpoint() != binding.endpoint()
                })
            });
            if run_managed_instance(&shutdown, change, |stop| adapter.run(stop))
                .await?
                .is_break()
            {
                break;
            }
        } else {
            wait_change(&mut active, &shutdown, |settings| {
                settings.webhook.is_some()
            })
            .await;
        }
    }
    Ok(())
}

async fn run_managed_instance<F>(
    shutdown: &CancellationToken,
    change: impl Future<Output = ()>,
    start: impl FnOnce(CancellationToken) -> F,
) -> Result<ControlFlow<()>, StoreError>
where
    F: Future<Output = Result<(), StoreError>>,
{
    let local = shutdown.child_token();
    let work = start(local.clone());
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result.map(|()| ControlFlow::Break(())),
        _ = change => {
            local.cancel();
            work.await?;
            Ok(ControlFlow::Continue(()))
        }
    }
}

async fn wait_change<T>(
    active: &mut watch::Receiver<T>,
    shutdown: &CancellationToken,
    differs: impl Fn(&T) -> bool,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            result = active.changed() => if result.is_err() || differs(&active.borrow()) { return; }
        }
    }
}

async fn prepare_webhook(
    store: &MessageStoreHandle,
    binding: WebhookBinding,
) -> Result<WebhookAdapter, ComponentError> {
    match store
        .require_delivery_target(binding.namespace().clone(), binding.target().clone())
        .await
    {
        Ok(()) => {}
        Err(StoreError::NamespaceNotFound) => {
            return Err(io::Error::other("configured webhook namespace does not exist").into());
        }
        Err(StoreError::TargetNotFound) => {
            return Err(io::Error::other("configured webhook target does not exist").into());
        }
        Err(error) => return Err(error.into()),
    }
    Ok(WebhookAdapter::new(
        store.clone(),
        binding,
        WebhookSettings::default(),
    )?)
}

fn component_error(
    result: Result<ComponentResult, JoinError>,
    unexpected_exit: bool,
) -> Option<ComponentError> {
    match result {
        Err(error) => Some(error.into()),
        Ok((name, Err(error))) => {
            tracing::error!(component = name, "broker component failed");
            Some(error)
        }
        Ok((name, Ok(()))) if unexpected_exit => {
            Some(io::Error::other(format!("{name} stopped unexpectedly")).into())
        }
        Ok((_, Ok(()))) => None,
    }
}

#[cfg(test)]
mod tests;
