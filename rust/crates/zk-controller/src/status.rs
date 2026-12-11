use std::collections::BTreeMap;

use ensemble_config::GoQuoted;
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Pod},
    },
    apimachinery::pkg::apis::meta::v1::Time,
};
use zk_api::{
    Condition, DiscoveryStatus, Endpoints, MemberStatus, OperationStatus, ZookeeperCluster,
    ZookeeperClusterStatus,
};
use zk_build::{REVISION_ANNOTATION, Resources, client_hostname, client_port, selector_labels};

use crate::{
    CONFIG_HASH_ANNOTATION, Observation, ZOOKEEPER_CONTAINER_NAME, annotation, is_pod_ready,
    normalize_operation, operation_active, pod_id, pod_name, recovery_satisfied,
    template_annotation,
};

#[derive(Clone, Copy)]
pub struct StatusResources<'a> {
    pub stateful_set: Option<&'a StatefulSet>,
    pub discovery: Option<&'a ConfigMap>,
    pub config_hash: &'a str,
}

impl<'a> From<&'a Resources> for StatusResources<'a> {
    fn from(resources: &'a Resources) -> Self {
        Self {
            stateful_set: Some(&resources.stateful_set),
            discovery: resources.discovery.as_ref(),
            config_hash: &resources.config_hash,
        }
    }
}

pub fn compute_status(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    resources: Option<StatusResources<'_>>,
    operation: OperationStatus,
    domain: &str,
    now: &Time,
) -> ZookeeperClusterStatus {
    let mut status = cluster.status.clone();
    status.observed_generation = cluster.metadata.generation.unwrap_or_default();
    status.members = member_statuses(cluster, obs);
    status.leader = obs.leader_pod().to_owned();
    status.ready_replicas = obs.ready_count();
    status.replicas = obs.observed_replicas();
    status.quorum = obs.quorum_of(cluster);

    let desired_tag = &cluster.spec.image.tag;
    let running_tag = majority_tag(&obs.pods);
    status.current_version = if running_tag.is_empty() {
        desired_tag
    } else {
        running_tag
    }
    .to_owned();
    status.target_version = if status.current_version == *desired_tag {
        String::new()
    } else {
        desired_tag.clone()
    };

    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or_default();
    let admin = &cluster.spec.config.admin_server;
    status.endpoints = Endpoints {
        client: format!(
            "{}:{}",
            client_hostname(cluster, domain),
            client_port(cluster)
        ),
        external: obs.external_client.clone(),
        headless: format!("{name}-headless.{namespace}.svc.{domain}"),
        admin: if admin.enabled.unwrap_or(true) {
            format!("{name}-admin.{namespace}.svc.{domain}:{}", admin.port)
        } else {
            String::new()
        },
    };
    status.discovery =
        resources
            .and_then(|res| res.discovery)
            .map_or_else(DiscoveryStatus::default, |cm| DiscoveryStatus {
                config_map_name: cm.metadata.name.clone().unwrap_or_default(),
                hash: cm
                    .data
                    .as_ref()
                    .and_then(|data| data.get("ZOOKEEPER_DISCOVERY_HASH"))
                    .cloned()
                    .unwrap_or_default(),
            });
    status.operation = normalize_operation(operation);
    status.selector = selector_labels(cluster)
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    status.conditions = conditions(cluster, obs, resources, &status.operation, now);
    status
}

fn member_statuses(cluster: &ZookeeperCluster, obs: &Observation) -> Vec<MemberStatus> {
    let make_status = |id, name: String, pod: Option<&Pod>, version: String| {
        let runtime = obs.status_by_pod(&name);
        let role = match runtime
            .map(|member| member.role.to_ascii_lowercase())
            .as_deref()
        {
            Some("leader") => "Leader",
            Some("follower") => "Follower",
            Some("observer") => "Observer",
            _ => "Unknown",
        };
        MemberStatus {
            id,
            pod_name: name,
            version,
            role: role.into(),
            ready: pod.is_some_and(is_pod_ready),
            synced: runtime.is_some_and(|member| member.synced),
        }
    };
    if let Some(config) = &obs.config
        && !config.members.is_empty()
    {
        let pods_by_id: BTreeMap<_, _> = obs
            .pods
            .iter()
            .map(|pod| (pod_id(pod_name(pod)), pod))
            .collect();
        let cluster_name = cluster.metadata.name.as_deref().unwrap_or_default();
        return config
            .members
            .iter()
            .map(|member| {
                let pod = pods_by_id.get(&member.id).copied();
                let name = pod.map_or_else(
                    || format!("{cluster_name}-{}", member.id.wrapping_sub(1)),
                    |pod| pod_name(pod).to_owned(),
                );
                let mut tag = pod.map(pod_zookeeper_tag).unwrap_or_default();
                if tag.is_empty() {
                    tag = &cluster.spec.image.tag;
                }
                make_status(member.id, name, pod, tag.to_owned())
            })
            .collect();
    }
    obs.pods
        .iter()
        .map(|pod| {
            let name = pod_name(pod);
            make_status(
                pod_id(name),
                name.into(),
                Some(pod),
                pod_zookeeper_tag(pod).into(),
            )
        })
        .collect()
}

fn pod_zookeeper_tag(pod: &Pod) -> &str {
    pod.spec
        .as_ref()
        .and_then(|spec| {
            spec.containers
                .iter()
                .find(|container| container.name == ZOOKEEPER_CONTAINER_NAME)
        })
        .map(|container| tag_of_image(container.image.as_deref().unwrap_or_default()))
        .unwrap_or_default()
}

pub fn tag_of_image(image: &str) -> &str {
    image
        .rsplit_once(':')
        .filter(|(_, tag)| !tag.contains('/'))
        .map(|(_, tag)| tag)
        .unwrap_or(image)
}

/// Go may choose either tied tag because its count map has an unspecified iteration order.
fn majority_tag(pods: &[Pod]) -> &str {
    let tags = pods
        .iter()
        .flat_map(|pod| pod.spec.iter().flat_map(|spec| &spec.containers))
        .filter(|container| container.name == ZOOKEEPER_CONTAINER_NAME)
        .map(|container| tag_of_image(container.image.as_deref().unwrap_or_default()));
    let mut counts = BTreeMap::new();
    for tag in tags {
        *counts.entry(tag).or_insert(0) += 1;
    }
    let mut best = ("", 0);
    for (tag, count) in counts {
        if count > best.1 {
            best = (tag, count);
        }
    }
    best.0
}

fn find_condition<'a>(conditions: &'a [Condition], kind: &str) -> Option<&'a Condition> {
    conditions.iter().find(|condition| condition.type_ == kind)
}

fn set_condition(conditions: &mut Vec<Condition>, mut condition: Condition, now: &Time) {
    if let Some(existing) = conditions
        .iter_mut()
        .find(|existing| existing.type_ == condition.type_)
    {
        condition.last_transition_time = if existing.status == condition.status {
            existing.last_transition_time.clone()
        } else {
            Some(now.clone())
        };
        *existing = condition;
    } else {
        condition.last_transition_time = Some(now.clone());
        conditions.push(condition);
    }
}

fn condition(kind: &str, value: bool, reason: &str, message: String, generation: i64) -> Condition {
    Condition {
        type_: kind.into(),
        status: if value { "True" } else { "False" }.into(),
        reason: reason.into(),
        message,
        observed_generation: generation,
        last_transition_time: None,
    }
}

pub fn paused_status(cluster: &ZookeeperCluster, now: &Time) -> ZookeeperClusterStatus {
    let mut status = cluster.status.clone();
    set_condition(
        &mut status.conditions,
        condition(
            "Progressing",
            true,
            "ReconciliationPaused",
            "reconciliation is paused by spec.operation.paused".into(),
            cluster.metadata.generation.unwrap_or_default(),
        ),
        now,
    );
    status
}

fn conditions(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    resources: Option<StatusResources<'_>>,
    op: &OperationStatus,
    now: &Time,
) -> Vec<Condition> {
    let mut conditions = cluster.status.conditions.clone();
    let generation = cluster.metadata.generation.unwrap_or_default();
    let stopped = cluster.spec.operation.stopped;
    let recovery_pending =
        !stopped && cluster.status.recovery_replicas != 0 && !recovery_satisfied(cluster, obs);
    let available = obs.available() && !stopped && !recovery_pending;
    let ready = obs.ready_voting();
    let leader = GoQuoted(obs.leader_pod().as_bytes());

    let (available_reason, available_message) = if stopped {
        (
            "Stopped",
            "cluster is stopped by spec.operation.stopped".into(),
        )
    } else if recovery_pending {
        (
            "RecoveryPending",
            format!(
                "waiting for recorded recovery membership: {ready}/{} voters ready, version {}, leader {leader}",
                cluster.status.recovery_replicas,
                GoQuoted(cluster.status.recovery_version.as_bytes())
            ),
        )
    } else if available {
        (
            "QuorumFormed",
            format!(
                "{ready} ready members ({} required), leader {leader}",
                obs.quorum_of(cluster)
            ),
        )
    } else {
        (
            "QuorumNotFormed",
            format!(
                "waiting for quorum: {ready} ready, {}/{} members, leader {leader}",
                obs.ready_count(),
                obs.pods.len()
            ),
        )
    };
    set_condition(
        &mut conditions,
        condition(
            "Available",
            available,
            available_reason,
            available_message.clone(),
            generation,
        ),
        now,
    );

    let config_ready = configuration_ready(cluster, obs, resources);
    let generation_changed = cluster.status.observed_generation != generation;
    let active = operation_active(op);
    let (progress_reason, progress_message) = if active {
        (op.type_.as_str(), op.message.clone())
    } else if generation_changed {
        ("Reconciling", "processing a new spec generation".into())
    } else if !config_ready {
        (
            "RolloutPending",
            "waiting for all pods to use the current configuration".into(),
        )
    } else {
        ("Stable", "cluster is at the desired revision".into())
    };
    set_condition(
        &mut conditions,
        condition(
            "Progressing",
            active || generation_changed || !config_ready,
            progress_reason,
            progress_message,
            generation,
        ),
        now,
    );

    let previous = &cluster.status.conditions;
    let quorum_lost = find_condition(previous, "Available")
        .is_some_and(|condition| condition.status == "True")
        || find_condition(previous, "Degraded")
            .is_some_and(|condition| condition.reason == "QuorumLost");
    let (degraded, degraded_reason, degraded_message) = if op.phase == "Failed" {
        (true, "OperationFailed", op.message.clone())
    } else if !stopped && quorum_lost && !available {
        (true, "QuorumLost", available_message)
    } else if stopped {
        (false, "Healthy", "cluster is stopped".into())
    } else {
        (false, "Healthy", "quorum is available".into())
    };
    set_condition(
        &mut conditions,
        condition(
            "Degraded",
            degraded,
            degraded_reason,
            degraded_message,
            generation,
        ),
        now,
    );

    let (config_reason, config_message) = if config_ready {
        ("PodsAtRevision", "all pods use the current configuration")
    } else {
        (
            "RolloutPending",
            "waiting for pods to use the current configuration",
        )
    };
    set_condition(
        &mut conditions,
        condition(
            "ConfigurationReady",
            config_ready,
            config_reason,
            config_message.into(),
            generation,
        ),
        now,
    );
    conditions
}

fn configuration_ready(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    resources: Option<StatusResources<'_>>,
) -> bool {
    if cluster.spec.operation.stopped && obs.pods.is_empty() {
        return true;
    }
    let Some(resources) = resources else {
        return false;
    };
    if obs.pods.len() as i32 != cluster.spec.replicas || obs.ready_voting() != cluster.spec.replicas
    {
        return false;
    }
    obs.pods.iter().all(|pod| {
        annotation(&pod.metadata, CONFIG_HASH_ANNOTATION) == resources.config_hash
            && resources.stateful_set.is_none_or(|set| {
                annotation(&pod.metadata, REVISION_ANNOTATION)
                    == template_annotation(set, REVISION_ANNOTATION)
            })
    })
}
