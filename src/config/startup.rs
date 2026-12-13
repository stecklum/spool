//! Resolve the launch profile and its telemetry defaults once, before binding listeners.
use crate::broker::access::AccessConfig;
use std::{env, io};

pub(crate) enum Profile {
    Container,
    Managed(Box<AccessConfig>),
    Configured,
}

#[derive(Clone, Copy, Default, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Export {
    #[default]
    Off,
    Otlp,
}

pub(crate) struct Startup {
    pub profile: Profile,
    pub export: Export,
    pub capture_local: bool,
}

impl Startup {
    pub fn from_env(container: bool) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let explicit = [
            "SPOOL_API_TOKEN",
            "SPOOL_API_TOKEN_FILE",
            "SPOOL_OAUTH2_CONFIG",
            "SPOOL_AUTHORIZATION_CONFIG",
            "SPOOL_ADMIN_ENABLED",
            "SPOOL_ADMIN_OIDC_ISSUER",
            "SPOOL_ADMIN_OIDC_CLIENT_ID",
            "SPOOL_ADMIN_OIDC_SECRET_FILE",
            "SPOOL_ADMIN_RECOVERY_ORIGIN",
            "SPOOL_ADMIN_RECOVERY_BIND",
        ]
        .into_iter()
        .any(|name| env::var_os(name).is_some());
        let profile = match AccessConfig::from_env()? {
            Some(auth) => Profile::Managed(Box::new(auth)),
            None if container && !explicit => Profile::Container,
            None => Profile::Configured,
        };
        let capture_local = match &profile {
            Profile::Container => true,
            Profile::Managed(auth) => auth.management.is_some(),
            Profile::Configured => env::var("SPOOL_ADMIN_ENABLED").as_deref() == Ok("1"),
        };
        let export = match env::var("SPOOL_TELEMETRY").as_deref() {
            Ok("off") => Export::Off,
            Ok("otlp") => Export::Otlp,
            Err(env::VarError::NotPresent) if matches!(profile, Profile::Container) => Export::Off,
            Err(env::VarError::NotPresent) => Export::Otlp,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SPOOL_TELEMETRY must be otlp or off",
                )
                .into());
            }
        };
        Ok(Self {
            profile,
            export,
            capture_local,
        })
    }
}
