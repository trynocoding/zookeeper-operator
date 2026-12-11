//! Kubernetes API operations for the ZooKeeper controller.

mod apply;
mod credentials;
mod lease;
mod managed_fields;
mod operations;

pub use apply::controller_ref;
pub use credentials::OperatorCredential;
pub use lease::{
    LEADER_ELECTION_ID, LEASE_DURATION, LeaseCandidate, LeaseOutcome, RENEW_DEADLINE, RETRY_PERIOD,
};
pub use operations::{EvictionOutcome, FinalizeOutcome, Kubernetes};

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Error as KubeError;

pub const FIELD_MANAGER: &str = "zookeeper-operator";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Api(#[from] KubeError),
    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
    #[error(transparent)]
    StatusPatch(#[from] zk_controller::StatusPatchError),
    #[error("{0}")]
    Policy(String),
    #[error("{action} {kind} {name}: {source}")]
    Write {
        action: &'static str,
        kind: &'static str,
        name: String,
        #[source]
        source: KubeError,
    },
}

fn namespace(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.namespace.as_deref(), "namespace")
}

fn name(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.name.as_deref(), "name")
}

fn uid(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.uid.as_deref(), "UID")
}

fn metadata_value<'a>(value: Option<&'a str>, field: &str) -> Result<&'a str, Error> {
    value
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::Policy(format!("Kubernetes object is missing metadata {field}")))
}

fn code(error: &KubeError) -> Option<u16> {
    match error {
        KubeError::Api(status) => Some(status.code),
        _ => None,
    }
}
