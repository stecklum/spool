use super::{Active, ConfigurationError, Document};
use crate::broker::{
    delivery::DeliveryTarget,
    operations::monitoring,
    scope::Scope,
    security::{
        authorization::AuthorizationPolicy,
        oauth2::{OAuth2Config, OAuth2Verifier},
        rate_limit::RateLimits,
    },
    store::{StoreError, actor::MessageStoreHandle},
    webhook::WebhookBinding,
};
use reqwest::Url;
use std::sync::Arc;

pub(super) async fn prepare(
    store: &MessageStoreHandle,
    document: &Document,
    previous: Option<&Active>,
    outbound: Option<&[String]>,
    target_access: bool,
    monitoring_file: Option<&str>,
) -> Result<Active, ConfigurationError> {
    let authorization = if target_access {
        AuthorizationPolicy::default()
    } else {
        AuthorizationPolicy::parse(document.authorization_toml.as_bytes())
            .map_err(ConfigurationError::Invalid)?
    };
    let oauth2 = if target_access || document.oauth2_toml.trim().is_empty() {
        None
    } else {
        Some(
            OAuth2Config::parse(document.oauth2_toml.as_bytes())
                .map_err(ConfigurationError::Invalid)?,
        )
    };
    let saved_monitoring = parse_monitoring(&document.monitoring_toml)?;
    let deployed_monitoring = monitoring_file.map(parse_monitoring).transpose()?;
    let webhook = document
        .webhook
        .as_ref()
        .map(|setting| {
            let namespace = setting
                .namespace
                .parse()
                .map_err(|_| ConfigurationError::Invalid("Invalid webhook namespace."))?;
            let target = DeliveryTarget::parse_reference(&setting.target)
                .ok_or(ConfigurationError::Invalid("Invalid webhook target."))?;
            WebhookBinding::try_new(namespace, target, &setting.url)
                .map_err(|_| ConfigurationError::Invalid("Invalid webhook URL."))
        })
        .transpose()?;
    for namespace in authorization
        .namespaces()
        .chain(oauth2.iter().flat_map(|config| config.namespaces()))
    {
        store.get_namespace(namespace.clone()).await.map_err(|error| {
            configuration_reference(error, "Application authorization or broker OAuth 2.0 references a missing namespace. Create it before applying this configuration.")
        })?;
    }
    // Targets from the deployment file may be provisioned after the broker starts.
    // The sampler checks that they exist before reporting a fresh snapshot.
    for target in saved_monitoring.iter().flatten() {
        store
            .require_delivery_target(target.namespace.clone(), target.target.clone())
            .await
            .map_err(|error| {
                configuration_reference(
                    error,
                    "Statistics monitoring references a missing queue or subscription.",
                )
            })?;
    }
    if let Some(binding) = &webhook {
        store
            .require_delivery_target(binding.namespace().clone(), binding.target().clone())
            .await
            .map_err(|error| {
                configuration_reference(
                    error,
                    "Webhook delivery references a missing queue or subscription.",
                )
            })?;
    }
    let mut history = Vec::new();
    if document.history_targets.len() > 32 {
        return Err(ConfigurationError::Invalid(
            "At most 32 historical targets are supported.",
        ));
    }
    for target in &document.history_targets {
        let (kind, target_name) = target
            .target
            .split_once(':')
            .ok_or(ConfigurationError::Invalid("Invalid history target."))?;
        let (name, subscription) = if kind == "subscription" {
            let (topic, sub) = target_name
                .split_once('/')
                .ok_or(ConfigurationError::Invalid("Invalid history subscription."))?;
            (topic, Some(sub.to_owned()))
        } else {
            (target_name, None)
        };
        let scope = Scope {
            namespace: Some(target.namespace.clone()),
            kind: Some(kind.to_owned()),
            name: Some(name.to_owned()),
            subscription,
        };
        scope.validate().map_err(ConfigurationError::Invalid)?;
        if history.contains(&scope) {
            return Err(ConfigurationError::Invalid("Duplicate history target."));
        }
        if kind == "topic" {
            store
                .require_topic_for_admin(
                    target
                        .namespace
                        .parse()
                        .map_err(|_| ConfigurationError::Invalid("Invalid namespace."))?,
                    name.parse()
                        .map_err(|_| ConfigurationError::Invalid("Invalid topic."))?,
                )
                .await
                .map_err(|error| {
                    configuration_reference(
                        error,
                        "Telemetry history references a topic that does not exist.",
                    )
                })?;
        } else {
            store
                .require_delivery_target(
                    target
                        .namespace
                        .parse()
                        .map_err(|_| ConfigurationError::Invalid("Invalid namespace."))?,
                    DeliveryTarget::parse_reference(&target.target)
                        .ok_or(ConfigurationError::Invalid("Invalid history target."))?,
                )
                .await
                .map_err(|error| {
                    configuration_reference(
                        error,
                        "Telemetry history references a missing queue or subscription.",
                    )
                })?;
        }
        history.push(scope);
    }
    let unchanged_oauth =
        previous.is_some_and(|active| active.oauth2_source == document.oauth2_toml);
    let unchanged_webhook =
        previous.is_some_and(|active| active.webhook_source == document.webhook);
    if let Some(allowed) = outbound {
        if !unchanged_oauth && let Some(config) = &oauth2 {
            require_origin(config.key_endpoint(), allowed)?;
        }
        if !unchanged_webhook && let Some(binding) = &webhook {
            require_origin(binding.endpoint(), allowed)?;
        }
    }
    let oauth2 = match (oauth2, previous.filter(|_| unchanged_oauth)) {
        (_, Some(active)) => active.oauth2.clone(),
        (Some(config), None) => Some(Arc::new(OAuth2Verifier::load(config).await.map_err(
            |_| {
                ConfigurationError::Invalid("Could not verify the configured OAuth2 JWKS endpoint.")
            },
        )?)),
        (None, None) => None,
    };
    let limits = Arc::new(
        previous
            .map(|config| config.limits.reconfigured(&authorization))
            .unwrap_or_else(|| RateLimits::new(&authorization)),
    );
    Ok(Active {
        authorization: Arc::new(authorization),
        oauth2,
        limits,
        webhook,
        monitoring: deployed_monitoring.unwrap_or(saved_monitoring),
        history,
        oauth2_source: document.oauth2_toml.clone(),
        authorization_source: document.authorization_toml.clone(),
        webhook_source: document.webhook.clone(),
    })
}

fn parse_monitoring(source: &str) -> Result<Option<Vec<monitoring::Target>>, ConfigurationError> {
    if source.trim().is_empty() {
        return Ok(None);
    }
    let targets = monitoring::parse(source.as_bytes()).map_err(ConfigurationError::Invalid)?;
    Ok((!targets.is_empty()).then_some(targets))
}

fn configuration_reference(error: StoreError, message: &'static str) -> ConfigurationError {
    match error {
        StoreError::NamespaceNotFound | StoreError::TopicNotFound | StoreError::TargetNotFound => {
            ConfigurationError::Invalid(message)
        }
        error => error.into(),
    }
}

fn require_origin(url: &Url, allowed: &[String]) -> Result<(), ConfigurationError> {
    if allowed
        .iter()
        .any(|allowed| *allowed == url.origin().ascii_serialization())
    {
        Ok(())
    } else {
        Err(ConfigurationError::Invalid(
            "Add this destination to SPOOL_ADMIN_OUTBOUND_ORIGINS before applying it.",
        ))
    }
}
