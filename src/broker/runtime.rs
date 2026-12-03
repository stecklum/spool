use std::{
    collections::HashSet, error::Error, future::Future, io, ops::ControlFlow, path::PathBuf,
    sync::Arc,
};

use tokio::{
    net::TcpListener,
    sync::watch,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::config::BrokerConfig;

use super::{
    admin::{
        AdminSettings, Console, Deployment,
        configuration::{self, Active, Configuration, Document},
    },
    api,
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
    auth: Option<super::access::AccessConfig>,
) -> Result<(), ComponentError> {
    if let Some(auth) = auth {
        return run_target_deployment(auth).await;
    }
    let admin = AdminSettings::from_env()?;
    let database =
        PathBuf::from(std::env::var("SPOOL_BROKER_DB").unwrap_or_else(|_| "spool.db".into()));
    let persisted = configuration::stored(&database)?;
    let config = BrokerConfig::from_env(admin.is_some() || persisted.is_some())?;
    let signal = shutdown_signal()?;
    let listener = TcpListener::bind(config.bind_addr).await?;
    let shutdown = CancellationToken::new();
    let runtime = run_configured(listener, config, shutdown.clone(), admin, persisted);
    tokio::pin!(runtime);
    tokio::select! {
        biased;
        signal = signal => {
            shutdown.cancel();
            let result = runtime.await;
            signal?;
            result
        },
        result = &mut runtime => result,
    }
}

#[cfg(not(unix))]
async fn run_target_deployment(_auth: super::access::AccessConfig) -> Result<(), ComponentError> {
    Err(io::Error::other("SPOOL_AUTH_CONFIG requires Unix control socket support").into())
}

#[cfg(unix)]
async fn run_target_deployment(auth: super::access::AccessConfig) -> Result<(), ComponentError> {
    use crate::config::TargetNetwork;

    let auth = Arc::new(auth);
    let network = TargetNetwork::from_env()?;
    if let Some(management) = &auth.management {
        network.validate_listener(management.bind_addr)?;
    }
    if let Some(amqp) = &auth.amqp {
        network.validate_listener(amqp.bind_addr)?;
    }
    let signal = shutdown_signal()?;
    let shutdown = CancellationToken::new();
    let runtime = run_target(network, auth, shutdown.clone());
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
async fn run_target(
    network: crate::config::TargetNetwork,
    auth: Arc<super::access::AccessConfig>,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    let persisted = configuration::stored(&network.database_path)?;
    let (store, worker) = start_message_store(network.database_path.clone()).await?;
    let result = serve_target(network, auth, store, shutdown, persisted).await;
    let joined = worker.join().await.map_err(ComponentError::from);
    result.and(joined)
}

#[cfg(unix)]
async fn serve_target(
    network: crate::config::TargetNetwork,
    auth: Arc<super::access::AccessConfig>,
    store: MessageStoreHandle,
    shutdown: CancellationToken,
    persisted: Option<(i64, Document)>,
) -> Result<(), ComponentError> {
    use super::{access::Access, control};

    let access = Access::start(store.clone(), auth.clone()).await?;
    if access.snapshot().revision == 0 {
        tracing::info!("Broker is waiting for its first access policy");
    }
    let control = control::Listener::bind(&auth.control.socket, &auth.control.allowed_uids).await?;
    let settings = auth
        .management
        .as_ref()
        .map(|management| AdminSettings::for_target(&management.origin, &management.oidc))
        .transpose()?;
    let outbound = settings
        .as_ref()
        .map(|settings| settings.outbound.clone())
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
    let meter = super::metrics::meter();
    let _channel_gauge = store.observe_channel(&meter);
    let _ready_gauge = health.observe(&meter, shutdown.clone());
    let statistics = Statistics::enabled();
    statistics.set_enabled(configuration.active.borrow().monitoring.is_some());
    let _statistics_gauges = statistics.observe(&meter);
    let authentication = api::target::DataAccess::new(access.clone(), &auth.data)?;
    let data_router = api::target::data(
        store.clone(),
        authentication.clone(),
        health.clone(),
        shutdown.clone(),
    );
    let management = match (&auth.management, settings) {
        (Some(management), Some(settings)) => {
            let listener = TcpListener::bind(management.bind_addr).await?;
            let console = Console::new_target(
                settings,
                store.clone(),
                configuration.clone(),
                access.clone(),
                health.clone(),
                shutdown.clone(),
                Deployment {
                    bind_address: listener.local_addr()?.to_string(),
                    database: network.database_path.clone(),
                    telemetry: std::env::var("SPOOL_TELEMETRY").unwrap_or_else(|_| "otlp".into()),
                    version: env!("CARGO_PKG_VERSION"),
                },
            )
            .await?
            .with_statistics(statistics.clone());
            let router = api::target::management(
                store.clone(),
                access.clone(),
                &management.oauth2,
                health.clone(),
                shutdown.clone(),
            )?
            .merge(console.clone().router());
            Some((listener, router, console))
        }
        _ => None,
    };

    let mut components = JoinSet::new();
    #[cfg(feature = "experimental-amqp")]
    if let Some(config) = &auth.amqp {
        let amqp = super::amqp::Listener::bind(config, authentication)?;
        let access = access.clone();
        let store = store.clone();
        let stop = shutdown.clone();
        components.spawn(async move {
            (
                "AMQP listener",
                amqp.serve(access, store, stop).await.map_err(Into::into),
            )
        });
    }
    let stop = shutdown.clone();
    let poll = health.clone();
    let health_store = store.clone();
    components.spawn(async move {
        poll.monitor(health_store, stop).await;
        ("health monitor", Ok(()))
    });

    let stop = shutdown.clone();
    let active = configuration.active.subscribe();
    components.spawn(async move {
        (
            "statistics sampler",
            run_managed_statistics(statistics, network.database_path, active, stop).await,
        )
    });

    let stop = shutdown.clone();
    let active = configuration.active.subscribe();
    let worker = store.clone();
    components.spawn(async move {
        (
            "webhook adapter",
            run_managed_webhook(worker, active, stop, true).await,
        )
    });

    let stop = shutdown.clone();
    let max_key_ttl = auth
        .data
        .api_keys
        .enabled
        .then_some(auth.data.api_keys.max_ttl);
    components.spawn(async move {
        (
            "local control",
            control
                .serve(store, access, max_key_ttl, stop)
                .await
                .map_err(ComponentError::from),
        )
    });

    let stop = shutdown.clone();
    components
        .spawn(async move { serve_http("data listener", data_listener, data_router, stop).await });
    if let Some((listener, router, console)) = management {
        components.spawn(async move {
            console.sample().await;
            ("console telemetry", Ok(()))
        });
        let stop = shutdown.clone();
        components
            .spawn(async move { serve_http("management listener", listener, router, stop).await });
    }
    supervise(components, shutdown).await
}

#[cfg(unix)]
async fn serve_http(
    name: &'static str,
    listener: TcpListener,
    router: axum::Router,
    stop: CancellationToken,
) -> ComponentResult {
    tracing::info!(component = name, bind_addr = ?listener.local_addr().ok(), "broker listening");
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(stop.cancelled_owned())
        .await
        .map_err(ComponentError::from);
    (name, result)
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
    run_configured(listener, config, shutdown, None, None).await
}

async fn run_configured(
    listener: TcpListener,
    config: BrokerConfig,
    shutdown: CancellationToken,
    settings: Option<AdminSettings>,
    persisted: Option<(i64, Document)>,
) -> Result<(), ComponentError> {
    config.validate_listener(listener.local_addr()?)?;
    let (store, worker) = start_message_store(config.database_path.clone()).await?;
    let result = serve_broker(listener, &store, config, shutdown, settings, persisted).await;

    drop(store);
    let joined = worker.join().await.map_err(ComponentError::from);
    result.and(joined)
}

async fn serve_broker(
    listener: TcpListener,
    store: &MessageStoreHandle,
    config: BrokerConfig,
    shutdown: CancellationToken,
    settings: Option<AdminSettings>,
    persisted: Option<(i64, Document)>,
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
        Some(binding) => Some(prepare_webhook(store, binding).await?),
        None => None,
    };
    let health = Health::default();
    let meter = super::metrics::meter();
    let _channel_gauge = store.observe_channel(&meter);
    let _ready_gauge = health.observe(&meter, shutdown.clone());
    let statistics = if monitoring.is_some() || configured.is_some() {
        Statistics::enabled()
    } else {
        Statistics::default()
    };
    let _statistics_gauges = statistics.observe(&meter);
    let mut router = if let Some(settings) = &configured {
        statistics.set_enabled(settings.active.borrow().monitoring.is_some());
        api::with_managed_access(
            store.clone(),
            api_token.clone(),
            shutdown.clone(),
            health.clone(),
            statistics.clone(),
            settings.active.subscribe(),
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
                    telemetry: std::env::var("SPOOL_TELEMETRY").unwrap_or_else(|_| "otlp".into()),
                    version: env!("CARGO_PKG_VERSION"),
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

    let mut components = JoinSet::new();
    if let Some(settings) = configured {
        let active = settings.active.subscribe();
        let stats = statistics.clone();
        let path = database_path.clone();
        let stop = shutdown.clone();
        components.spawn(async move {
            (
                "statistics sampler",
                run_managed_statistics(stats, path, active, stop).await,
            )
        });
        let active = settings.active.subscribe();
        let worker = store.clone();
        let stop = shutdown.clone();
        components.spawn(async move {
            (
                "webhook adapter",
                run_managed_webhook(worker, active, stop, false).await,
            )
        });
    }
    if let Some(console) = console {
        let telemetry = console.clone();
        components.spawn(async move {
            telemetry.sample().await;
            ("console telemetry", Ok(()))
        });
        if let Some(listener) = recovery_listener {
            let stop = shutdown.clone();
            components.spawn(async move {
                let result = axum::serve(listener, console.for_recovery().router())
                    .with_graceful_shutdown(stop.cancelled_owned())
                    .await
                    .map_err(ComponentError::from);
                ("console recovery listener", result)
            });
        }
    }
    if let Some(targets) = monitoring {
        let statistics_shutdown = shutdown.clone();
        components.spawn(async move {
            (
                "statistics sampler",
                statistics
                    .run(database_path, targets, statistics_shutdown)
                    .await
                    .map_err(ComponentError::from),
            )
        });
    }
    let health_shutdown = shutdown.clone();
    let health_store = store.clone();
    components.spawn(async move {
        health.monitor(health_store, health_shutdown).await;
        ("health monitor", Ok(()))
    });
    let server_shutdown = shutdown.clone();
    components.spawn(async move {
        let result = axum::serve(listener, router)
            .with_graceful_shutdown(server_shutdown.cancelled_owned())
            .await
            .map_err(ComponentError::from);
        ("HTTP server", result)
    });
    if let Some(adapter) = adapter {
        let adapter_shutdown = shutdown.clone();
        components.spawn(async move {
            (
                "webhook adapter",
                adapter
                    .run(adapter_shutdown)
                    .await
                    .map_err(ComponentError::from),
            )
        });
    }
    supervise(components, shutdown).await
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

async fn supervise(
    mut components: JoinSet<ComponentResult>,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    let mut first_error = tokio::select! {
        biased;
        _ = shutdown.cancelled() => None,
        result = components.join_next() => result.and_then(|result| component_error(result, !shutdown.is_cancelled())),
    };
    let reason = if first_error.is_some() {
        "component_failure"
    } else {
        "shutdown_requested"
    };
    tracing::info!(reason, "Broker shutdown started");
    shutdown.cancel();
    while let Some(result) = components.join_next().await {
        let failure = component_error(result, false);
        first_error = first_error.or(failure);
    }
    first_error.map_or(Ok(()), Err)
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
