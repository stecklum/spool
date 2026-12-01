use std::{collections::HashMap, fs::File, io::Read, path::Path};

use reqwest::Url;
use serde::Deserialize;

use crate::broker::message::EntityName;

use super::valid_external_id;

const MAX_CONFIG_BYTES: usize = 128 * 1024;
const MAX_BINDINGS: usize = 256;

pub(crate) struct OAuth2Config {
    pub(super) issuer: String,
    pub(super) audience: String,
    pub(super) jwks_url: Url,
    pub(super) bindings: HashMap<(String, String), LocalIdentity>,
}

pub(super) struct LocalIdentity {
    pub(super) namespace: EntityName,
    pub(super) application: EntityName,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    issuer: String,
    audience: String,
    jwks_url: String,
    #[serde(default)]
    bindings: Vec<RawBinding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBinding {
    subject: String,
    client_id: String,
    namespace: String,
    application: String,
}

impl OAuth2Config {
    pub(in crate::broker) fn key_endpoint(&self) -> &Url {
        &self.jwks_url
    }

    pub(crate) fn load(path: &Path) -> Result<Self, &'static str> {
        if path.as_os_str().is_empty() {
            return Err("OAuth2 configuration path must not be empty");
        }
        let mut contents = Vec::new();
        File::open(path)
            .map_err(|_| "could not open OAuth2 configuration file")?
            .take(MAX_CONFIG_BYTES as u64 + 1)
            .read_to_end(&mut contents)
            .map_err(|_| "could not read OAuth2 configuration file")?;
        Self::parse(&contents)
    }

    pub(crate) fn parse(contents: &[u8]) -> Result<Self, &'static str> {
        if contents.len() > MAX_CONFIG_BYTES {
            return Err("OAuth2 configuration exceeds 128 KiB");
        }
        let raw: RawConfig = toml::from_str(
            std::str::from_utf8(contents).map_err(|_| "OAuth2 configuration must be UTF-8")?,
        )
        .map_err(|_| "invalid OAuth2 TOML configuration")?;
        let issuer = https_url(&raw.issuer)
            .ok_or("OAuth2 issuer must be an HTTPS URL without credentials or fragments")?;
        if issuer.query().is_some() {
            return Err("OAuth2 issuer must not contain a query");
        }
        let jwks_url = https_url(&raw.jwks_url)
            .ok_or("OAuth2 JWKS URL must use HTTPS without credentials or fragments")?;
        if raw.audience.is_empty() || raw.audience.chars().any(char::is_control) {
            return Err("OAuth2 audience must be nonempty and contain no control characters");
        }
        if raw.bindings.len() > MAX_BINDINGS {
            return Err("OAuth2 configuration has more than 256 bindings");
        }
        let mut bindings = HashMap::new();
        for binding in raw.bindings {
            if !valid_external_id(&binding.subject) || !valid_external_id(&binding.client_id) {
                return Err("invalid OAuth2 subject or client ID");
            }
            let local = LocalIdentity {
                namespace: binding
                    .namespace
                    .parse()
                    .map_err(|_| "invalid OAuth2 binding namespace")?,
                application: binding
                    .application
                    .parse()
                    .map_err(|_| "invalid OAuth2 binding application")?,
            };
            if bindings
                .insert((binding.subject, binding.client_id), local)
                .is_some()
            {
                return Err("duplicate OAuth2 identity binding");
            }
        }
        Ok(Self {
            issuer: raw.issuer,
            audience: raw.audience,
            jwks_url,
            bindings,
        })
    }

    pub(crate) fn namespaces(&self) -> impl Iterator<Item = &EntityName> {
        self.bindings.values().map(|identity| &identity.namespace)
    }

    #[cfg(test)]
    pub(crate) fn for_loopback_test(contents: &str, endpoint: Url) -> Self {
        assert_eq!(endpoint.scheme(), "http");
        assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
        let mut config = Self::parse(contents.as_bytes()).unwrap();
        config.jwks_url = endpoint;
        config
    }
}

fn https_url(value: &str) -> Option<Url> {
    let (_, suffix) = value.split_once("://")?;
    let authority = suffix.split(['/', '?', '#']).next()?;
    if authority.is_empty()
        || authority.contains('@')
        || value.contains('\\')
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let url = Url::parse(value).ok()?;
    (url.scheme() == "https"
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none())
    .then_some(url)
}
