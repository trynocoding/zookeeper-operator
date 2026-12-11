use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use serde::{Deserialize, Serialize};

use crate::{
    kubernetes::Condition,
    serde_compat::{default_on_null, is_default},
};

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MemberStatus {
    #[serde(deserialize_with = "default_on_null")]
    pub id: i32,
    #[serde(deserialize_with = "default_on_null")]
    pub pod_name: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub role: String,
    #[serde(deserialize_with = "default_on_null")]
    pub ready: bool,
    #[serde(deserialize_with = "default_on_null")]
    pub synced: bool,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub version: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Endpoints {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub client: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub external: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub headless: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub admin: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct DiscoveryStatus {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub config_map_name: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub hash: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct OperationStatus {
    #[serde(
        rename = "type",
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub type_: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub phase: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub message: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub progress: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub plan_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Time>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Time>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ZookeeperClusterStatus {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub pending_join: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub recovery_replicas: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub recovery_version: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub observed_generation: i64,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub conditions: Vec<Condition>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub members: Vec<MemberStatus>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub leader: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub quorum: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub replicas: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub ready_replicas: i32,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub current_version: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub target_version: String,
    #[serde(deserialize_with = "default_on_null")]
    pub endpoints: Endpoints,
    #[serde(deserialize_with = "default_on_null")]
    pub discovery: DiscoveryStatus,
    #[serde(deserialize_with = "default_on_null")]
    pub operation: OperationStatus,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub selector: String,
}
