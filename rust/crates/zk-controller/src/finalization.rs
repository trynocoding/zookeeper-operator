use k8s_openapi::{
    api::{
        apps::v1::StatefulSet, core::v1::PersistentVolumeClaim, policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::{apis::meta::v1::ObjectMeta, util::intstr::IntOrString},
};
use zk_api::ZookeeperCluster;

use crate::{DATA_VOLUME, TRANSACTION_LOG_VOLUME};

pub const FINALIZER: &str = "zookeeper.operator.io/finalizer";
pub const CLUSTER_UID_LABEL: &str = "zookeeper.operator.io/cluster-uid";

#[derive(Debug, PartialEq, Eq)]
pub enum ReconcileEntry {
    Finalize,
    EnsureFinalizer,
    Pause,
    Reconcile,
}

pub fn reconcile_entry(cluster: &ZookeeperCluster) -> ReconcileEntry {
    if cluster.metadata.deletion_timestamp.is_some() {
        ReconcileEntry::Finalize
    } else if !has_finalizer(cluster) {
        ReconcileEntry::EnsureFinalizer
    } else if cluster.spec.operation.paused {
        ReconcileEntry::Pause
    } else {
        ReconcileEntry::Reconcile
    }
}

fn has_finalizer(cluster: &ZookeeperCluster) -> bool {
    cluster
        .metadata
        .finalizers
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|value| value == FINALIZER)
}

pub fn controlled_by(metadata: &ObjectMeta, uid: &str) -> bool {
    metadata
        .owner_references
        .as_deref()
        .unwrap_or_default()
        .iter()
        .find(|owner| owner.controller == Some(true))
        .is_some_and(|owner| owner.uid == uid)
}

pub fn owned_object(metadata: &ObjectMeta, cluster: &ZookeeperCluster) -> bool {
    let uid = cluster.metadata.uid.as_deref().unwrap_or_default();
    !uid.is_empty() && controlled_by(metadata, uid)
}

pub fn pvc_belongs_to(cluster: &ZookeeperCluster, pvc: &PersistentVolumeClaim) -> bool {
    let uid = cluster.metadata.uid.as_deref().unwrap_or_default();
    !uid.is_empty()
        && pvc
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(CLUSTER_UID_LABEL))
            .is_some_and(|owner| owner == uid)
}

pub fn should_delete_pvc(cluster: &ZookeeperCluster, name: &str) -> bool {
    match name.split_once('-').map(|(prefix, _)| prefix) {
        Some(DATA_VOLUME) => cluster.spec.storage.data.reclaim_policy == "Delete",
        Some(TRANSACTION_LOG_VOLUME) => cluster
            .spec
            .storage
            .transaction_log
            .as_ref()
            .is_some_and(|volume| volume.reclaim_policy == "Delete"),
        _ => false,
    }
}

pub enum FinalizationStep<'a> {
    Done,
    DeleteStatefulSet(&'a StatefulSet),
    AwaitStatefulSet,
    DeleteClaim(&'a PersistentVolumeClaim),
    AwaitClaim,
    CleanupDiscovery { retained: usize, unverified: usize },
}

/// Claims are considered only after an owned StatefulSet has disappeared.
pub fn plan_finalization<'a>(
    cluster: &ZookeeperCluster,
    stateful_set: Option<&'a StatefulSet>,
    claims: &'a [PersistentVolumeClaim],
) -> FinalizationStep<'a> {
    if !has_finalizer(cluster) {
        return FinalizationStep::Done;
    }
    if let Some(set) = stateful_set.filter(|set| owned_object(&set.metadata, cluster)) {
        if set.metadata.deletion_timestamp.is_none() {
            return FinalizationStep::DeleteStatefulSet(set);
        }
        return FinalizationStep::AwaitStatefulSet;
    }
    let mut retained = 0;
    let mut unverified = 0;
    for claim in claims {
        if !pvc_belongs_to(cluster, claim) {
            unverified += 1;
        } else if !should_delete_pvc(cluster, claim.metadata.name.as_deref().unwrap_or_default()) {
            retained += 1;
        } else if claim.metadata.deletion_timestamp.is_none() {
            return FinalizationStep::DeleteClaim(claim);
        } else {
            return FinalizationStep::AwaitClaim;
        }
    }
    FinalizationStep::CleanupDiscovery {
        retained,
        unverified,
    }
}

fn int_value(value: &IntOrString) -> i64 {
    match value {
        IntOrString::Int(value) => i64::from(*value),
        IntOrString::String(value) => value.parse().unwrap_or_default(),
    }
}

pub fn membership_disruptions_blocked(
    cluster: &ZookeeperCluster,
    live: &PodDisruptionBudget,
    desired: &PodDisruptionBudget,
) -> bool {
    owned_object(&live.metadata, cluster)
        && live
            .spec
            .as_ref()
            .and_then(|spec| spec.min_available.as_ref())
            .is_some_and(|floor| {
                let desired_floor = desired
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.min_available.as_ref())
                    .map_or(0, int_value);
                int_value(floor) >= desired_floor
            })
        && live.status.as_ref().map_or_else(
            || live.metadata.generation.unwrap_or_default() == 0,
            |status| {
                status.observed_generation.unwrap_or_default()
                    == live.metadata.generation.unwrap_or_default()
                    && status.disruptions_allowed == 0
                    && status
                        .disrupted_pods
                        .as_ref()
                        .is_none_or(|pods| pods.is_empty())
            },
        )
}
