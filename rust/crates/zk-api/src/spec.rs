use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    Affinity, LocalObjectReference, Toleration, TopologySpreadConstraint,
};
use serde::{Deserialize, Serialize};

use crate::{
    Quantity,
    kubernetes::{self, ResourceRequirements},
    serde_compat::{default_on_null, is_default},
};

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ImageSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub repository: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub tag: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub pull_policy: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AutopurgeSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub snap_retain_count: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub purge_interval: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AdminServerSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub port: i32,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MetricsSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub port: i32,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ConfigSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub tick_time: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub init_limit: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub sync_limit: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_client_cnxns: Option<i32>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub global_outstanding_limit: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub snap_count: i64,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub pre_alloc_size: i32,
    #[serde(deserialize_with = "default_on_null")]
    pub autopurge: AutopurgeSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub admin_server: AdminServerSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub metrics: MetricsSpec,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub four_letter_word_whitelist: Vec<String>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub extra: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct StorageVolumeSpec {
    #[serde(deserialize_with = "default_on_null")]
    pub size: Quantity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_class_name: Option<String>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub access_modes: Vec<String>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub volume_mode: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub reclaim_policy: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub ephemeral: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct StorageSpec {
    #[serde(deserialize_with = "default_on_null")]
    pub data: StorageVolumeSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transaction_log: Option<StorageVolumeSpec>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct JVMSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heap_size: Option<Quantity>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub extra_options: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SchedulingSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub node_selector: BTreeMap<String, String>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "kubernetes::tolerations"
    )]
    pub tolerations: Vec<Toleration>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "kubernetes::affinity"
    )]
    pub affinity: Option<Affinity>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "kubernetes::topology_spread"
    )]
    pub topology_spread_constraints: Vec<TopologySpreadConstraint>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub priority_class_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_grace_period_seconds: Option<i64>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PodMetadata {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub labels: BTreeMap<String, String>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub annotations: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct LoggingSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub level: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub format: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MetricsObservabilitySpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub service_monitor: bool,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub prometheus_rule: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ObservabilitySpec {
    #[serde(deserialize_with = "default_on_null")]
    pub metrics: MetricsObservabilitySpec,
    #[serde(deserialize_with = "default_on_null")]
    pub logging: LoggingSpec,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct DisruptionBudgetSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_available: Option<i32>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct UpgradeSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub strategy: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct OperationSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub paused: bool,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub stopped: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct DiscoverySpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServiceConfig {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub annotations: BTreeMap<String, String>,
    #[serde(
        rename = "type",
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub type_: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServiceSpec {
    #[serde(deserialize_with = "default_on_null")]
    pub client: ServiceConfig,
    #[serde(deserialize_with = "default_on_null")]
    pub admin: ServiceConfig,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClientTLSSpec {
    #[serde(deserialize_with = "default_on_null")]
    pub secret_name: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClientAuthSpec {
    #[serde(deserialize_with = "default_on_null")]
    pub users_secret_name: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ZookeeperClusterSpec {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub replicas: i32,
    #[serde(deserialize_with = "default_on_null")]
    pub image: ImageSpec,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "kubernetes::pull_secrets"
    )]
    pub image_pull_secrets: Vec<LocalObjectReference>,
    #[serde(rename = "clientTLS", skip_serializing_if = "Option::is_none")]
    pub client_tls: Option<ClientTLSSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_auth: Option<ClientAuthSpec>,
    #[serde(deserialize_with = "default_on_null")]
    pub config: ConfigSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub storage: StorageSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub resources: ResourceRequirements,
    #[serde(deserialize_with = "default_on_null")]
    pub jvm: JVMSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub scheduling: SchedulingSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub pod_metadata: PodMetadata,
    #[serde(deserialize_with = "default_on_null")]
    pub observability: ObservabilitySpec,
    #[serde(deserialize_with = "default_on_null")]
    pub disruption_budget: DisruptionBudgetSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub upgrade: UpgradeSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub operation: OperationSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub discovery: DiscoverySpec,
    #[serde(deserialize_with = "default_on_null")]
    pub services: ServiceSpec,
}
