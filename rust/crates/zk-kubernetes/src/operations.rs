use k8s_openapi::{
    NamespaceResourceScope,
    api::{
        apps::v1::StatefulSet,
        core::v1::{PersistentVolumeClaim, Pod, Service},
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};
use kube::{
    Api, Client, Config, Resource,
    api::{
        DeleteParams, EvictParams, ListParams, Patch, PatchParams, Preconditions, PropagationPolicy,
    },
};
use serde::de::DeserializeOwned;
use serde_json::json;
use zk_api::{ZookeeperCluster, ZookeeperClusterStatus};
use zk_build::{claim_labels, client_port, load_balancer_client_endpoints, selector_labels};
use zk_controller::{
    BootstrapClaims, FINALIZER, FinalizationStep, Observation, check_scale_up_claim, controlled_by,
    owned_object, plan_finalization, pod_name, pod_ordinal, scale_up_claim_names, status_patch,
};

use crate::{Error, code, name, namespace, uid};

#[derive(Clone)]
pub struct Kubernetes {
    pub(crate) client: Client,
}

#[derive(Debug, PartialEq, Eq)]
pub enum EvictionOutcome {
    Evicted,
    PodMissing,
    BudgetBlocked,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FinalizeOutcome {
    Wait,
    Done,
    Cleaned { retained: usize, unverified: usize },
}

impl Kubernetes {
    pub fn from_client(client: Client) -> Self {
        Self { client }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn from_config(mut config: Config) -> Result<Self, Error> {
        // A PDB denial must return to the reconciler and trigger observation
        // before another eviction is considered.
        config.default_retry = false;
        Ok(Self::from_client(Client::try_from(config)?))
    }

    pub fn namespaced<K>(&self, namespace: &str) -> Api<K>
    where
        K: Resource<DynamicType = (), Scope = NamespaceResourceScope>,
    {
        Api::namespaced(self.client.clone(), namespace)
    }

    pub async fn read_workload(&self, cluster: &ZookeeperCluster) -> Result<Observation, Error> {
        let Some(set) = self.read_stateful_set(cluster).await? else {
            return Ok(Observation::default());
        };
        let (pods, unowned_pods) = self.read_pods(cluster, &set).await?;
        Ok(Observation {
            stateful_set: Some(set),
            pods,
            unowned_pods,
            ..Default::default()
        })
    }

    pub async fn read_stateful_set(
        &self,
        cluster: &ZookeeperCluster,
    ) -> Result<Option<StatefulSet>, Error> {
        let ns = namespace(&cluster.metadata)?;
        let name = name(&cluster.metadata)?;
        let Some(set) = self.namespaced::<StatefulSet>(ns).get_opt(name).await? else {
            return Ok(None);
        };
        if !owned_object(&set.metadata, cluster) {
            return Err(Error::Policy(format!(
                "StatefulSet {name} is not controlled by {name}"
            )));
        }
        Ok(Some(set))
    }

    pub async fn read_pods(
        &self,
        cluster: &ZookeeperCluster,
        set: &StatefulSet,
    ) -> Result<(Vec<Pod>, i32), Error> {
        let ns = namespace(&cluster.metadata)?;
        let uid = uid(&set.metadata)?;
        let selector = format_selector(selector_labels(cluster));
        let pods = self
            .namespaced::<Pod>(ns)
            .list(&ListParams::default().labels(&selector))
            .await?;
        let total_pods = pods.items.len() as i32;
        let mut owned: Vec<_> = pods
            .items
            .into_iter()
            .filter(|pod| controlled_by(&pod.metadata, uid))
            .collect();
        owned.sort_unstable_by_key(|pod| pod_ordinal(pod_name(pod)));
        let unowned_pods = total_pods - owned.len() as i32;
        Ok((owned, unowned_pods))
    }

    pub async fn external_client(&self, cluster: &ZookeeperCluster) -> Result<String, Error> {
        if cluster.spec.services.client.type_ != "LoadBalancer" {
            return Ok(String::new());
        }
        let name = format!("{}-client", name(&cluster.metadata)?);
        let api = self.namespaced::<Service>(namespace(&cluster.metadata)?);
        let Some(service) = api.get_opt(&name).await? else {
            return Ok(String::new());
        };
        if !owned_object(&service.metadata, cluster) {
            return Ok(String::new());
        }
        Ok(load_balancer_client_endpoints(
            &service,
            client_port(cluster),
        ))
    }

    pub async fn disruptions_blocked(
        &self,
        cluster: &ZookeeperCluster,
        desired: &PodDisruptionBudget,
    ) -> Result<bool, Error> {
        let api = self.namespaced::<PodDisruptionBudget>(namespace(&cluster.metadata)?);
        let live = api.get_opt(name(&desired.metadata)?).await?;
        Ok(live.as_ref().is_some_and(|live| {
            zk_controller::membership_disruptions_blocked(cluster, live, desired)
        }))
    }

    pub async fn persist_status(
        &self,
        cluster: &ZookeeperCluster,
        desired: &ZookeeperClusterStatus,
        require_version: bool,
    ) -> Result<ZookeeperCluster, Error> {
        let ns = namespace(&cluster.metadata)?;
        let name = name(&cluster.metadata)?;
        let patch = status_patch(cluster, desired, require_version)?;
        Ok(self
            .namespaced::<ZookeeperCluster>(ns)
            .patch_status(name, &PatchParams::default(), &Patch::Merge(patch))
            .await?)
    }

    pub async fn ensure_finalizer(&self, cluster: &ZookeeperCluster) -> Result<bool, Error> {
        let mut finalizers = cluster.metadata.finalizers.clone().unwrap_or_default();
        if finalizers.iter().any(|value| value == FINALIZER) {
            return Ok(false);
        }
        finalizers.push(FINALIZER.into());
        self.patch_finalizers(cluster, Some(finalizers)).await?;
        Ok(true)
    }

    pub async fn remove_finalizer(&self, cluster: &ZookeeperCluster) -> Result<(), Error> {
        let Some(mut finalizers) = cluster.metadata.finalizers.clone() else {
            return Ok(());
        };
        let before = finalizers.len();
        finalizers.retain(|value| value != FINALIZER);
        if before != finalizers.len() {
            self.patch_finalizers(cluster, (!finalizers.is_empty()).then_some(finalizers))
                .await?;
        }
        Ok(())
    }

    async fn patch_finalizers(
        &self,
        cluster: &ZookeeperCluster,
        finalizers: Option<Vec<String>>,
    ) -> Result<(), Error> {
        let ns = namespace(&cluster.metadata)?;
        let name = name(&cluster.metadata)?;
        let patch = json!({"metadata":{"finalizers":finalizers}});
        self.namespaced::<ZookeeperCluster>(ns)
            .patch(name, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
        Ok(())
    }

    pub async fn bootstrap_claims(&self, cluster: &ZookeeperCluster) -> Result<(), Error> {
        let ns = namespace(&cluster.metadata)?;
        let guard = BootstrapClaims::new(cluster).map_err(Error::Policy)?;
        let api = self.namespaced::<PersistentVolumeClaim>(ns);
        let labels = format_selector(selector_labels(cluster));
        for claim in api
            .list(&ListParams::default().labels(&labels))
            .await?
            .items
        {
            guard.check_listed(&claim).map_err(Error::Policy)?;
        }
        for lookup in guard.lookups() {
            let claim = api.get_opt(&lookup.name).await?;
            guard
                .check_one(&lookup, claim.as_ref())
                .map_err(Error::Policy)?;
        }
        Ok(())
    }

    pub async fn scale_up_claims(
        &self,
        cluster: &ZookeeperCluster,
        set: &StatefulSet,
        from: i32,
        to: i32,
    ) -> Result<(), Error> {
        let api = self.namespaced::<PersistentVolumeClaim>(namespace(&cluster.metadata)?);
        for name in scale_up_claim_names(cluster, set, from, to) {
            if let Some(claim) = api.get_opt(&name).await? {
                check_scale_up_claim(cluster, &name, &claim).map_err(Error::Policy)?;
            }
        }
        Ok(())
    }

    pub async fn finalize_resources(
        &self,
        cluster: &ZookeeperCluster,
    ) -> Result<FinalizeOutcome, Error> {
        if cluster
            .metadata
            .finalizers
            .as_deref()
            .unwrap_or_default()
            .iter()
            .all(|value| value != FINALIZER)
        {
            return Ok(FinalizeOutcome::Done);
        }
        let ns = namespace(&cluster.metadata)?;
        let set_api = self.namespaced::<StatefulSet>(ns);
        let set = set_api.get_opt(name(&cluster.metadata)?).await?;
        match plan_finalization(cluster, set.as_ref(), &[]) {
            FinalizationStep::DeleteStatefulSet(set) => {
                Self::delete_uid(&set_api, &set.metadata, Some(PropagationPolicy::Foreground))
                    .await?;
                return Ok(FinalizeOutcome::Wait);
            }
            FinalizationStep::AwaitStatefulSet => return Ok(FinalizeOutcome::Wait),
            _ => {}
        }
        let claims_api = self.namespaced::<PersistentVolumeClaim>(ns);
        let selector = format_selector(claim_labels(cluster));
        let claims = claims_api
            .list(&ListParams::default().labels(&selector))
            .await?;
        match plan_finalization(cluster, None, &claims.items) {
            FinalizationStep::DeleteClaim(claim) => {
                Self::delete_uid(&claims_api, &claim.metadata, None).await?;
                Ok(FinalizeOutcome::Wait)
            }
            FinalizationStep::AwaitClaim => Ok(FinalizeOutcome::Wait),
            FinalizationStep::CleanupDiscovery {
                retained,
                unverified,
            } => Ok(FinalizeOutcome::Cleaned {
                retained,
                unverified,
            }),
            _ => unreachable!("only PVCs are considered after the StatefulSet check"),
        }
    }

    pub async fn finish_finalization(&self, cluster: &ZookeeperCluster) -> Result<(), Error> {
        self.delete_owned_discovery(cluster).await?;
        self.remove_finalizer(cluster).await
    }

    pub async fn restart_pod(&self, pod: &Pod, bypass_pdb: bool) -> Result<EvictionOutcome, Error> {
        let api = self.namespaced::<Pod>(namespace(&pod.metadata)?);
        if bypass_pdb {
            let deleted = Self::delete_uid(&api, &pod.metadata, None).await?;
            return Ok(if deleted {
                EvictionOutcome::Evicted
            } else {
                EvictionOutcome::PodMissing
            });
        }
        let name = name(&pod.metadata)?;
        let uid = uid(&pod.metadata)?;
        let params = EvictParams {
            delete_options: Some(DeleteParams {
                preconditions: Some(Preconditions {
                    uid: Some(uid.into()),
                    resource_version: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        match api.evict(name, &params).await {
            Ok(_) => Ok(EvictionOutcome::Evicted),
            Err(error) if code(&error) == Some(404) => Ok(EvictionOutcome::PodMissing),
            Err(error) if code(&error) == Some(429) => Ok(EvictionOutcome::BudgetBlocked),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn delete_uid<K>(
        api: &Api<K>,
        metadata: &ObjectMeta,
        propagation: Option<PropagationPolicy>,
    ) -> Result<bool, Error>
    where
        K: Clone + DeserializeOwned + Resource<DynamicType = ()> + std::fmt::Debug,
    {
        let params = DeleteParams {
            propagation_policy: propagation,
            preconditions: Some(Preconditions {
                uid: Some(uid(metadata)?.into()),
                resource_version: None,
            }),
            ..Default::default()
        };
        match api.delete(name(metadata)?, &params).await {
            Ok(_) => Ok(true),
            Err(error) if code(&error) == Some(404) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

fn format_selector(labels: std::collections::BTreeMap<String, String>) -> String {
    labels
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}
