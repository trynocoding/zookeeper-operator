//! Reconciliation decisions over observed Kubernetes and ZooKeeper state.

mod finalization;
mod membership;
mod observation;
mod operation;
mod rollout;
mod status;
mod status_patch;
mod storage;

pub use finalization::*;
pub use membership::*;
pub use observation::*;
pub use operation::*;
pub use rollout::*;
pub use status::*;
pub use status_patch::*;
pub use storage::*;

pub const CONFIG_HASH_ANNOTATION: &str = "zookeeper.operator.io/config-hash";
pub const APPROVE_UPGRADE_ANNOTATION: &str = "zookeeper.operator.io/approve-upgrade";
pub const ALLOW_DOWNTIME_RESTART_ANNOTATION: &str = "zookeeper.operator.io/allow-downtime-restart";
pub const ZOOKEEPER_CONTAINER_NAME: &str = "zookeeper";
