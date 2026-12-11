//! Wire types for the installed `zookeeper.operator.io/v1alpha1` CRD.

mod kubernetes;
mod quantity;
mod serde_compat;
mod spec;
mod status;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ListMeta, ObjectMeta};
use k8s_openapi::{ListableResource, Metadata, NamespaceResourceScope, Resource};
use serde::{Deserialize, Serialize};

pub use kubernetes::{Condition, ResourceClaim, ResourceRequirements};
pub use quantity::{Quantity, QuantityError};
pub use spec::*;
pub use status::*;

use serde_compat::default_on_null;

/// The typed CR. `Default` is the Go wire zero value. The API server applies CRD defaults.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ZookeeperCluster {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub api_version: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    #[serde(
        deserialize_with = "default_on_null",
        serialize_with = "kubernetes::object_metadata"
    )]
    pub metadata: ObjectMeta,
    #[serde(deserialize_with = "default_on_null")]
    pub spec: ZookeeperClusterSpec,
    #[serde(deserialize_with = "default_on_null")]
    pub status: ZookeeperClusterStatus,
}

impl Resource for ZookeeperCluster {
    const API_VERSION: &'static str = "zookeeper.operator.io/v1alpha1";
    const GROUP: &'static str = "zookeeper.operator.io";
    const KIND: &'static str = "ZookeeperCluster";
    const VERSION: &'static str = "v1alpha1";
    const URL_PATH_SEGMENT: &'static str = "zookeeperclusters";
    type Scope = NamespaceResourceScope;
}

impl Metadata for ZookeeperCluster {
    type Ty = ObjectMeta;

    fn metadata(&self) -> &Self::Ty {
        &self.metadata
    }

    fn metadata_mut(&mut self) -> &mut Self::Ty {
        &mut self.metadata
    }
}

impl ListableResource for ZookeeperCluster {
    const LIST_KIND: &'static str = "ZookeeperClusterList";
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ZookeeperClusterList {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub api_version: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    #[serde(
        deserialize_with = "default_on_null",
        serialize_with = "kubernetes::list_metadata"
    )]
    pub metadata: ListMeta,
    /// Go distinguishes a nil slice (`null`) from an empty list (`[]`) here.
    pub items: Option<Vec<ZookeeperCluster>>,
}
