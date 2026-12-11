use std::{collections::BTreeMap, fmt};

use ensemble_config::{GoQuoted, Member};
use k8s_openapi::{api::core::v1::ConfigMap, apimachinery::pkg::apis::meta::v1::ObjectMeta};
use zk_api::ZookeeperCluster;

use crate::{
    ConfigError,
    config::{lower_property, operator_owned_property, render_config},
};

const HEADLESS_SUFFIX: &str = "-headless";
const MAX_CLUSTER_NAME: usize = 63 - HEADLESS_SUFFIX.len();

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigMapError {
    ClusterNameTooLong,
    InvalidServiceName(String),
    JvmWhitespace(usize),
    JvmManagedJaas(usize),
    JvmManagedProperty(usize),
    MissingManagedJaas,
    Config(ConfigError),
}

impl fmt::Display for ConfigMapError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClusterNameTooLong => write!(
                out,
                "metadata.name must be at most {MAX_CLUSTER_NAME} characters so generated Service names fit the 63-character DNS label limit"
            ),
            Self::InvalidServiceName(name) => write!(
                out,
                "generated Service name {} is invalid: a DNS-1035 label must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character (e.g. 'my-name',  or 'abc-123', regex used for validation is '[a-z]([-a-z0-9]*[a-z0-9])?')",
                GoQuoted(name.as_bytes())
            ),
            Self::JvmWhitespace(index) => {
                write!(out, "jvm.extraOptions[{index}] must not contain whitespace")
            }
            Self::JvmManagedJaas(index) => write!(
                out,
                "jvm.extraOptions[{index}] must not override the operator-managed JAAS configuration"
            ),
            Self::JvmManagedProperty(index) => write!(
                out,
                "jvm.extraOptions[{index}] must not override operator-managed properties"
            ),
            Self::MissingManagedJaas => out.write_str("missing managed JAAS configuration Secret"),
            Self::Config(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for ConfigMapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Self::Config(error) = self {
            Some(error)
        } else {
            None
        }
    }
}

pub struct ConfigMaps {
    pub dynamic: ConfigMap,
    pub static_config: ConfigMap,
    pub config_hash: String,
}

/// Renders the two configuration ConfigMaps owned by the operator.
pub fn render_config_maps(
    cluster: &ZookeeperCluster,
    members: &[Member],
    jaas_secret_name: &str,
) -> Result<ConfigMaps, ConfigMapError> {
    let name = cluster_name(cluster);
    validate_name(name)?;
    validate_jvm_options(&cluster.spec.jvm.extra_options)?;
    if cluster.spec.client_auth.is_some() && jaas_secret_name.is_empty() {
        return Err(ConfigMapError::MissingManagedJaas);
    }
    let rendered = render_config(cluster, members).map_err(ConfigMapError::Config)?;
    let static_config =
        static_config_map(cluster, &rendered.hash, rendered.zoo_cfg, rendered.logback);
    let mut data = BTreeMap::from([(
        "zoo.cfg.dynamic.seed".into(),
        go_json_string(&rendered.dynamic_seed),
    )]);
    if cluster.status.recovery_replicas != 0 {
        data.insert("recovery-required".into(), "true".into());
    }
    Ok(ConfigMaps {
        dynamic: ConfigMap {
            metadata: resource_metadata(cluster, format!("{name}-config")),
            data: Some(data),
            ..ConfigMap::default()
        },
        static_config,
        config_hash: rendered.hash,
    })
}

/// Builds an immutable ConfigMap for an already chosen static configuration hash.
pub fn static_config_map(
    cluster: &ZookeeperCluster,
    hash: &str,
    zoo_cfg: String,
    logback: String,
) -> ConfigMap {
    ConfigMap {
        metadata: resource_metadata(cluster, format!("{}-config-{hash}", cluster_name(cluster))),
        immutable: Some(true),
        data: Some(BTreeMap::from([
            ("zoo.cfg".into(), zoo_cfg),
            ("logback.xml".into(), logback),
        ])),
        ..ConfigMap::default()
    }
}

pub(crate) fn cluster_name(cluster: &ZookeeperCluster) -> &str {
    cluster.metadata.name.as_deref().unwrap_or_default()
}

pub(crate) fn resource_metadata(cluster: &ZookeeperCluster, name: String) -> ObjectMeta {
    ObjectMeta {
        name: Some(name),
        namespace: cluster
            .metadata
            .namespace
            .clone()
            .filter(|ns| !ns.is_empty()),
        labels: Some(common_labels(cluster)),
        ..ObjectMeta::default()
    }
}

pub fn selector_labels(cluster: &ZookeeperCluster) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/name".into(), "zookeeper".into()),
        (
            "app.kubernetes.io/instance".into(),
            cluster_name(cluster).into(),
        ),
        ("app.kubernetes.io/component".into(), "server".into()),
    ])
}

pub fn claim_labels(cluster: &ZookeeperCluster) -> BTreeMap<String, String> {
    let mut labels = selector_labels(cluster);
    labels.insert(
        "app.kubernetes.io/managed-by".into(),
        "zookeeper-operator".into(),
    );
    labels
}

pub fn common_labels(cluster: &ZookeeperCluster) -> BTreeMap<String, String> {
    let mut labels = claim_labels(cluster);
    labels.extend([
        ("app.kubernetes.io/part-of".into(), "zookeeper".into()),
        (
            "app.kubernetes.io/version".into(),
            label_value(&cluster.spec.image.tag),
        ),
        (
            "zookeeper.operator.io/cluster".into(),
            label_value(cluster_name(cluster)),
        ),
    ]);
    labels
}

fn label_value(input: &str) -> String {
    let ascii: String = input
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = ascii.trim_matches(['-', '_', '.']);
    trimmed[..trimmed.len().min(63)]
        .trim_end_matches(['-', '_', '.'])
        .into()
}

fn validate_name(name: &str) -> Result<(), ConfigMapError> {
    if name.len() > MAX_CLUSTER_NAME {
        return Err(ConfigMapError::ClusterNameTooLong);
    }
    // All four Service suffixes start with '-' and end with a lowercase letter.
    // The longest suffix determines the length limit and is checked first in Go.
    if !name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(ConfigMapError::InvalidServiceName(format!(
            "{name}{HEADLESS_SUFFIX}"
        )));
    }
    Ok(())
}

pub fn validate_jvm_options(options: &[String]) -> Result<(), ConfigMapError> {
    for (index, option) in options.iter().enumerate() {
        if option.chars().any(char::is_whitespace) {
            return Err(ConfigMapError::JvmWhitespace(index));
        }
        let property = lower_property(option.split('=').next().unwrap_or_default());
        if property == "-djava.security.auth.login.config" {
            return Err(ConfigMapError::JvmManagedJaas(index));
        }
        if let Some(key) = property.strip_prefix("-dzookeeper.")
            && (matches!(key, "skipacl" | "digestauthenticationprovider.superdigest")
                || operator_owned_property(key))
        {
            return Err(ConfigMapError::JvmManagedProperty(index));
        }
    }
    Ok(())
}

pub(crate) fn go_json_string(bytes: &[u8]) -> String {
    // Go JSON replaces every invalid byte, including incomplete UTF-8 sequences.
    let mut text = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        text.push_str(chunk.valid());
        for _ in chunk.invalid() {
            text.push('\u{fffd}');
        }
    }
    text
}
