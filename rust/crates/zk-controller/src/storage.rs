use k8s_openapi::api::{apps::v1::StatefulSet, core::v1::PersistentVolumeClaim};
use zk_api::ZookeeperCluster;

use crate::pvc_belongs_to;

pub const DATA_VOLUME: &str = "data";
pub const TRANSACTION_LOG_VOLUME: &str = "datalog";

/// Identity checks applied before initial creation or restart from recorded membership.
/// The caller first lists selector-matched claims, then performs the named lookups.
pub struct BootstrapClaims<'a> {
    cluster: &'a ZookeeperCluster,
    recovery: i32,
}

impl<'a> BootstrapClaims<'a> {
    pub fn new(cluster: &'a ZookeeperCluster) -> Result<Self, String> {
        let recovery = cluster.status.recovery_replicas;
        if !(0..=255).contains(&recovery) {
            return Err(format!(
                "status.recoveryReplicas must be between 0 and 255, got {recovery}"
            ));
        }
        Ok(Self { cluster, recovery })
    }

    pub fn check_listed(&self, claim: &PersistentVolumeClaim) -> Result<(), String> {
        if self.recovery != 0 && pvc_belongs_to(self.cluster, claim) {
            return Ok(());
        }
        Err(explicit_recovery_required(
            claim.metadata.name.as_deref().unwrap_or_default(),
        ))
    }

    pub fn lookups(&self) -> impl Iterator<Item = ClaimLookup> + '_ {
        let spec = &self.cluster.spec;
        let volumes = [
            (!spec.storage.data.ephemeral).then_some(DATA_VOLUME),
            spec.storage
                .transaction_log
                .as_ref()
                .filter(|log| !log.ephemeral)
                .map(|_| TRANSACTION_LOG_VOLUME),
        ];
        let limit = self.recovery.max(spec.replicas);
        let cluster_name = self.cluster.metadata.name.as_deref().unwrap_or_default();
        (0..limit).flat_map(move |ordinal| {
            volumes
                .into_iter()
                .flatten()
                .map(move |volume| ClaimLookup {
                    name: format!("{volume}-{cluster_name}-{ordinal}"),
                    ordinal,
                })
        })
    }

    pub fn check_one(
        &self,
        lookup: &ClaimLookup,
        found: Option<&PersistentVolumeClaim>,
    ) -> Result<(), String> {
        let required = self.recovery != 0 && lookup.ordinal < self.recovery;
        match found {
            None if required => Err(format!(
                "recorded recovery requires PVC {} to exist; restore the original volume before resuming",
                lookup.name
            )),
            None => Ok(()),
            Some(claim) if required && claim.metadata.deletion_timestamp.is_some() => Err(format!(
                "recorded recovery PVC {} is being deleted",
                claim.metadata.name.as_deref().unwrap_or_default()
            )),
            Some(claim) => self.check_listed(claim),
        }
    }
}

fn explicit_recovery_required(name: &str) -> String {
    format!("existing PVC {name} requires explicit recovery before creating a StatefulSet")
}

pub struct ClaimLookup {
    pub name: String,
    pub ordinal: i32,
}

pub fn scale_up_claim_names<'a>(
    cluster: &'a ZookeeperCluster,
    set: &'a StatefulSet,
    from: i32,
    to: i32,
) -> impl Iterator<Item = String> + 'a {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    set.spec
        .as_ref()
        .and_then(|spec| spec.volume_claim_templates.as_deref())
        .unwrap_or_default()
        .iter()
        .flat_map(move |template| {
            let volume = template.metadata.name.as_deref().unwrap_or_default();
            (from..to).map(move |ordinal| format!("{volume}-{name}-{ordinal}"))
        })
}

pub fn check_scale_up_claim(
    cluster: &ZookeeperCluster,
    name: &str,
    claim: &PersistentVolumeClaim,
) -> Result<(), String> {
    if claim.metadata.deletion_timestamp.is_some() {
        return Err(format!(
            "PVC {name} is being deleted; wait for deletion before scaling up"
        ));
    }
    if !pvc_belongs_to(cluster, claim) {
        let cluster_name = cluster.metadata.name.as_deref().unwrap_or_default();
        let uid = cluster.metadata.uid.as_deref().unwrap_or_default();
        return Err(format!(
            "PVC {name} already exists and is not owned by {cluster_name} (expected label {}={uid}); label or remove it explicitly",
            crate::CLUSTER_UID_LABEL
        ));
    }
    Ok(())
}
