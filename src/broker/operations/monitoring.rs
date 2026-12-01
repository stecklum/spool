use std::{collections::HashSet, fs::File, io::Read, path::Path};

use serde::Deserialize;

use crate::broker::{delivery::DeliveryTarget, message::EntityName};

const MAX_BYTES: u64 = 128 * 1024;
const MAX_TARGETS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Target {
    pub(crate) namespace: EntityName,
    pub(crate) target: DeliveryTarget,
}

impl Target {
    pub(super) fn reference(&self) -> String {
        match &self.target {
            DeliveryTarget::Queue(name) => format!("queue:{}", name.as_str()),
            DeliveryTarget::Subscription {
                topic,
                subscription,
            } => format!("subscription:{}/{}", topic.as_str(), subscription.as_str()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    targets: Vec<RawTarget>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTarget {
    namespace: String,
    target: String,
}

pub(crate) fn load(path: &Path) -> Result<Vec<Target>, &'static str> {
    let mut contents = Vec::new();
    File::open(path)
        .and_then(|file| file.take(MAX_BYTES + 1).read_to_end(&mut contents))
        .map_err(|_| "cannot read monitoring settings")?;
    parse(&contents)
}

pub(in crate::broker) fn parse(contents: &[u8]) -> Result<Vec<Target>, &'static str> {
    if contents.len() as u64 > MAX_BYTES {
        return Err("monitoring settings exceed 128 KiB");
    }
    let config: FileConfig = toml::from_str(
        std::str::from_utf8(contents).map_err(|_| "monitoring settings must be UTF-8")?,
    )
    .map_err(|_| "invalid monitoring TOML")?;
    if config.targets.len() > MAX_TARGETS {
        return Err("monitoring supports at most 32 targets");
    }
    let mut seen = HashSet::new();
    config
        .targets
        .into_iter()
        .map(|target| {
            let namespace: EntityName = target
                .namespace
                .parse()
                .map_err(|_| "invalid monitoring namespace")?;
            let target = DeliveryTarget::parse_reference(&target.target)
                .ok_or("invalid monitoring target")?;
            if !seen.insert((namespace.clone(), target.clone())) {
                return Err("duplicate monitoring target");
            }
            Ok(Target { namespace, target })
        })
        .collect()
}
