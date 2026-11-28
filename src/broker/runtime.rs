use std::{collections::HashSet, error::Error, io, sync::Arc};

use tokio::{
    net::TcpListener,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::config::{ApiToken, BrokerConfig};

use super::{
    api,
    security::{
        authorization::AuthorizationPolicy,
        oauth2::{OAuth2Config, OAuth2Verifier},
    },
    store::{
        StoreError,
        actor::{MessageStoreHandle, start_message_store},
    },
    webhook::{WebhookAdapter, WebhookBinding, WebhookSettings},
};

type ComponentError = Box<dyn Error + Send + Sync>;
type ComponentResult = (&'static str, Result<(), ComponentError>);

pub(crate) async fn run_broker() -> Result<(), ComponentError> {
    let config = BrokerConfig::from_env()?;
    let listener = TcpListener::bind(config.bind_addr).await?;
    let shutdown = CancellationToken::new();
    let runtime = run_broker_on(listener, config, shutdown.clone());
    tokio::pin!(runtime);
    tokio::select! {
        result = &mut runtime => result,
        signal = tokio::signal::ctrl_c() => {
            shutdown.cancel();
            let result = runtime.await;
            signal?;
            result
        }
    }
}

pub(crate) async fn run_broker_on(
    listener: TcpListener,
    config: BrokerConfig,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    let bind_addr = listener.local_addr()?;
    if !bind_addr.ip().is_loopback() {
        return Err(io::Error::other("broker listener must use a loopback address").into());
    }
    let (store, worker) = start_message_store(config.database_path).await?;
    let result = serve_broker(
        listener,
        &store,
        config.api_token,
        config.webhook,
        config.oauth2,
        config.authorization,
        shutdown,
    )
    .await;

    drop(store);
    let joined = worker.join().await.map_err(ComponentError::from);
    result.and(joined)
}

async fn serve_broker(
    listener: TcpListener,
    store: &MessageStoreHandle,
    token: ApiToken,
    webhook: Option<WebhookBinding>,
    oauth2: Option<OAuth2Config>,
    authorization: Option<AuthorizationPolicy>,
    shutdown: CancellationToken,
) -> Result<(), ComponentError> {
    {
        let namespaces = authorization
            .iter()
            .flat_map(AuthorizationPolicy::namespaces)
            .chain(oauth2.iter().flat_map(OAuth2Config::namespaces));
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
    let router = api::router(
        store.clone(),
        token,
        shutdown.clone(),
        oauth2,
        authorization.unwrap_or_default(),
    );
    tracing::info!(bind_addr = %listener.local_addr()?, "broker listening");

    let mut components = JoinSet::new();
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
