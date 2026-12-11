use k8s_openapi::{
    Resource as _,
    api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Service},
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::apis::meta::v1::OwnerReference,
};
use kube::{
    Api, Resource,
    api::{ApiResource, DynamicObject, Patch, PatchParams, PostParams},
};
use serde_json::{Value, to_value};
use zk_api::ZookeeperCluster;
use zk_build::{Resources, config_hash, static_config_map};
use zk_controller::{CONFIG_HASH_ANNOTATION, controlled_by, owned_object, template_annotation};

use crate::{
    Error, FIELD_MANAGER, Kubernetes, managed_fields::upgrade_patch, name, namespace, uid,
};

struct OwnedResource {
    kind: &'static str,
    api: ApiResource,
    object: DynamicObject,
}

impl OwnedResource {
    fn new<K: Resource<DynamicType = ()>>(wire: Value, kind: &'static str) -> Result<Self, Error> {
        Ok(Self {
            kind,
            api: ApiResource::erase::<K>(&()),
            object: serde_json::from_value(wire)?,
        })
    }
}

impl Kubernetes {
    /// Pin the running template for a membership transition. Only a stop can
    /// proceed with a missing ConfigMap that the current spec cannot reconstruct.
    pub async fn keep_running_revision(
        &self,
        cluster: &ZookeeperCluster,
        running: &StatefulSet,
        desired: &mut Resources,
        allow_missing: bool,
    ) -> Result<bool, Error> {
        let namespace = namespace(&cluster.metadata)?;
        let name = name(&cluster.metadata)?;
        let live_hash = template_annotation(running, CONFIG_HASH_ANNOTATION);
        let template = &running
            .spec
            .as_ref()
            .ok_or_else(|| Error::Policy("running StatefulSet has no spec".into()))?
            .template;
        let static_name = template
            .spec
            .as_ref()
            .and_then(|spec| spec.volumes.as_ref())
            .and_then(|volumes| {
                volumes
                    .iter()
                    .find(|volume| volume.name == "static-config" && volume.config_map.is_some())
            })
            .and_then(|volume| {
                volume
                    .config_map
                    .as_ref()
                    .map(|config| config.name.as_str())
            })
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                Error::Policy(format!(
                    "running revision {live_hash} has no static-config ConfigMap reference"
                ))
            })?;
        let expected = format!("{name}-config-{live_hash}");
        if static_name != expected {
            return Err(Error::Policy(format!(
                "running revision {live_hash} references static ConfigMap {static_name}, want {expected}"
            )));
        }
        let desired_hash = std::mem::replace(&mut desired.config_hash, live_hash.into());
        if let Some(spec) = desired.stateful_set.spec.as_mut() {
            spec.template = template.clone();
        }
        if let Some(current) = self
            .namespaced::<ConfigMap>(namespace)
            .get_opt(static_name)
            .await?
        {
            if !owned_object(&current.metadata, cluster) {
                return Err(Error::Policy(format!(
                    "ConfigMap {static_name} is not controlled by {name}"
                )));
            }
            let mut data = current.data.unwrap_or_default();
            let cfg = data.remove("zoo.cfg").unwrap_or_default();
            let log = data.remove("logback.xml").unwrap_or_default();
            if config_hash(cfg.as_bytes(), log.as_bytes()) != live_hash {
                return Err(Error::Policy(format!(
                    "static ConfigMap {static_name} content does not match running revision {live_hash}"
                )));
            }
            desired.static_config = static_config_map(cluster, live_hash, cfg, log);
            return Ok(true);
        }
        if desired_hash == live_hash {
            return Ok(true);
        }
        if allow_missing {
            return Ok(false);
        }
        Err(Error::Policy(format!(
            "running revision {live_hash} requires static ConfigMap {static_name}, which is missing; restore it or the running config before rebuilding pods"
        )))
    }

    /// Verify ownership of the whole bundle before the first mutation.
    pub async fn publish(
        &self,
        cluster: &ZookeeperCluster,
        resources: &Resources,
        publish_static_config: bool,
    ) -> Result<(), Error> {
        let ns = namespace(&cluster.metadata)?;
        let mut objects = vec![
            OwnedResource::new::<ConfigMap>(to_value(&resources.dynamic)?, "*v1.ConfigMap")?,
            OwnedResource::new::<Service>(to_value(&resources.headless_service)?, "*v1.Service")?,
            OwnedResource::new::<Service>(to_value(&resources.client_service)?, "*v1.Service")?,
            OwnedResource::new::<Service>(to_value(&resources.admin_service)?, "*v1.Service")?,
            OwnedResource::new::<Service>(to_value(&resources.metrics_service)?, "*v1.Service")?,
            OwnedResource::new::<PodDisruptionBudget>(
                to_value(&resources.pdb)?,
                "*v1.PodDisruptionBudget",
            )?,
        ];
        if let Some(discovery) = &resources.discovery {
            objects.push(OwnedResource::new::<ConfigMap>(
                to_value(discovery)?,
                "*v1.ConfigMap",
            )?);
        }
        if publish_static_config {
            objects.push(OwnedResource::new::<ConfigMap>(
                to_value(&resources.static_config)?,
                "*v1.ConfigMap",
            )?);
        }
        objects.push(OwnedResource::new::<StatefulSet>(
            zk_build::stateful_set_wire(&resources.stateful_set)?,
            "*v1.StatefulSet",
        )?);

        let mut verified = Vec::with_capacity(objects.len());
        for desired in objects {
            let api = Api::namespaced_with(self.client.clone(), ns, &desired.api);
            let current = owned_live(cluster, &api, &desired).await?;
            verified.push((desired, api, current));
        }
        for (desired, api, current) in verified {
            Self::apply_verified(cluster, api, desired, current).await?;
        }
        if resources.discovery.is_none() {
            self.delete_owned_discovery(cluster).await?;
        }
        Ok(())
    }

    pub async fn tighten_disruption_budget(
        &self,
        cluster: &ZookeeperCluster,
        floor: i32,
    ) -> Result<(), Error> {
        let ns = namespace(&cluster.metadata)?;
        let desired = OwnedResource::new::<PodDisruptionBudget>(
            to_value(zk_build::pod_disruption_budget(cluster, floor))?,
            "*v1.PodDisruptionBudget",
        )?;
        let api = Api::namespaced_with(self.client.clone(), ns, &desired.api);
        let current = owned_live(cluster, &api, &desired).await?;
        if let Some(current) = &current {
            let current_floor = serde_json::to_value(current)?
                .pointer("/spec/minAvailable")
                .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()));
            if current_floor.is_some_and(|current| current >= i64::from(floor)) {
                return Ok(());
            }
        }
        Self::apply_verified(cluster, api, desired, current).await
    }

    async fn apply_verified(
        cluster: &ZookeeperCluster,
        api: Api<DynamicObject>,
        mut desired: OwnedResource,
        live: Option<DynamicObject>,
    ) -> Result<(), Error> {
        let name = name(&desired.object.metadata)?.to_owned();
        let err = |action, source| Error::Write {
            action,
            kind: desired.kind,
            name: name.clone(),
            source,
        };
        desired.object.metadata.owner_references = Some(vec![controller_ref(cluster)?]);
        if let Some(mut live) = live {
            if let Some(patch) = upgrade_patch(&live.metadata)? {
                live = api
                    .patch(&name, &PatchParams::default(), &Patch::<()>::Json(patch))
                    .await
                    .map_err(|source| err("migrating managed fields on", source))?;
            }
            desired.object.metadata.resource_version = live.metadata.resource_version;
            api.patch(
                &name,
                &PatchParams::apply(FIELD_MANAGER).force(),
                &Patch::Apply(&desired.object),
            )
            .await
            .map_err(|source| err("applying", source))?;
        } else {
            let params = PostParams {
                field_manager: Some(FIELD_MANAGER.into()),
                ..Default::default()
            };
            api.create(&params, &desired.object)
                .await
                .map_err(|source| err("creating", source))?;
        }
        Ok(())
    }

    pub(crate) async fn delete_owned_discovery(
        &self,
        cluster: &ZookeeperCluster,
    ) -> Result<(), Error> {
        let api = self.namespaced::<ConfigMap>(namespace(&cluster.metadata)?);
        let discovery = format!("{}-discovery", name(&cluster.metadata)?);
        if let Some(current) = api.get_opt(&discovery).await?
            && controlled_by(&current.metadata, uid(&cluster.metadata)?)
        {
            Self::delete_uid(&api, &current.metadata, None).await?;
        }
        Ok(())
    }
}

async fn owned_live(
    cluster: &ZookeeperCluster,
    api: &Api<DynamicObject>,
    desired: &OwnedResource,
) -> Result<Option<DynamicObject>, Error> {
    let name = name(&desired.object.metadata)?;
    let current = api.get_opt(name).await?;
    if current
        .as_ref()
        .is_some_and(|current| !owned_object(&current.metadata, cluster))
    {
        let cluster_name = crate::name(&cluster.metadata)?;
        let cluster_uid = uid(&cluster.metadata)?;
        return Err(Error::Policy(format!(
            "{} {name} already exists and is not controlled by {cluster_name} (UID {cluster_uid})",
            desired.kind
        )));
    }
    Ok(current)
}

pub fn controller_ref(cluster: &ZookeeperCluster) -> Result<OwnerReference, Error> {
    Ok(OwnerReference {
        api_version: ZookeeperCluster::API_VERSION.into(),
        kind: ZookeeperCluster::KIND.into(),
        name: name(&cluster.metadata)?.into(),
        uid: uid(&cluster.metadata)?.into(),
        block_owner_deletion: Some(true),
        controller: Some(true),
    })
}
