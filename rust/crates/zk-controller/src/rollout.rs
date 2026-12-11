use k8s_openapi::{
    api::{apps::v1::StatefulSet, core::v1::Pod},
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};
use zk_api::ZookeeperCluster;
use zk_build::{REVISION_ANNOTATION, short_hash};

use crate::{
    ALLOW_DOWNTIME_RESTART_ANNOTATION, APPROVE_UPGRADE_ANNOTATION, Action, CONFIG_HASH_ANNOTATION,
    Observation, Plan, ZOOKEEPER_CONTAINER_NAME, can_force_rollout, membership_operation_active,
    pod_id, pod_name, pod_ordinal, quorum,
};

pub fn annotation<'a>(metadata: &'a ObjectMeta, key: &str) -> &'a str {
    metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(key))
        .map(String::as_str)
        .unwrap_or_default()
}

pub fn template_annotation<'a>(set: &'a StatefulSet, key: &str) -> &'a str {
    set.spec
        .as_ref()
        .and_then(|spec| spec.template.metadata.as_ref())
        .map(|metadata| annotation(metadata, key))
        .unwrap_or_default()
}

pub fn needs_rollout(obs: &Observation, desired: &StatefulSet) -> bool {
    let revision = template_annotation(desired, REVISION_ANNOTATION);
    let config = template_annotation(desired, CONFIG_HASH_ANNOTATION);
    obs.pods.iter().any(|pod| {
        annotation(&pod.metadata, REVISION_ANNOTATION) != revision
            || annotation(&pod.metadata, CONFIG_HASH_ANNOTATION) != config
    })
}

pub fn rollout_progress(obs: &Observation, desired: &StatefulSet) -> (i32, usize) {
    let Some(replicas) = desired.spec.as_ref().and_then(|spec| spec.replicas) else {
        return (0, 0);
    };
    let revision = template_annotation(desired, REVISION_ANNOTATION);
    let updated = obs
        .pods
        .iter()
        .filter(|pod| annotation(&pod.metadata, REVISION_ANNOTATION) == revision)
        .count();
    (replicas, updated)
}

pub fn allow_downtime_restart(cluster: &ZookeeperCluster) -> bool {
    matches!(
        annotation(&cluster.metadata, ALLOW_DOWNTIME_RESTART_ANNOTATION).trim(),
        "1" | "t" | "T" | "true" | "True" | "TRUE"
    )
}

fn pod_failed_locally(pod: &Pod) -> bool {
    pod.status.as_ref().is_some_and(|status| {
        matches!(
            status.phase.as_deref(),
            Some("Pending" | "Failed" | "Succeeded")
        ) || status
            .container_statuses
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|entry| entry.name == ZOOKEEPER_CONTAINER_NAME)
            .and_then(|entry| entry.state.as_ref())
            .is_some_and(|state| state.terminated.is_some() || state.waiting.is_some())
    })
}

fn stale_pod_restartable(
    obs: &Observation,
    pod: &Pod,
    revision: &str,
    pending_join: i32,
    allow_downtime: bool,
) -> bool {
    if pod.metadata.deletion_timestamp.is_some()
        || annotation(&pod.metadata, REVISION_ANNOTATION) == revision
    {
        return false;
    }
    let id = pod_id(pod_name(pod));
    if id == pending_join
        && !obs
            .config
            .as_ref()
            .is_some_and(|config| config.members.iter().any(|member| member.id == id))
    {
        return true;
    }
    (obs.voting_member(id) && pod_failed_locally(pod))
        || (allow_downtime && !obs.serving_member(pod))
}

fn within_limit(pod: &Pod, limit: i32) -> bool {
    limit < 0 || pod_ordinal(pod_name(pod)) < limit
}

pub(crate) fn safe_stale_pod<'a>(
    obs: &'a Observation,
    revision: &str,
    pending_join: i32,
    allow_downtime: bool,
    limit: i32,
) -> Option<&'a Pod> {
    if !revision_has_serving_voter(obs, revision) {
        return None;
    }
    let mut fallback = None;
    for pod in &obs.pods {
        if !within_limit(pod, limit)
            || !stale_pod_restartable(obs, pod, revision, pending_join, allow_downtime)
        {
            continue;
        }
        if obs.voting_member(pod_id(pod_name(pod))) {
            return Some(pod);
        }
        fallback = fallback.or(Some(pod));
    }
    fallback
}

pub fn revision_has_serving_voter(obs: &Observation, revision: &str) -> bool {
    !revision.is_empty()
        && obs.pods.iter().any(|pod| {
            annotation(&pod.metadata, REVISION_ANNOTATION) == revision
                && obs.voting_member(pod_id(pod_name(pod)))
                && obs.serving_voter(pod)
        })
}

#[derive(Debug)]
pub struct RolloutVictim<'a> {
    pub pod: &'a Pod,
    pub bypass_pdb: bool,
}

pub fn choose_rollout_victim<'a>(
    cluster: &ZookeeperCluster,
    obs: &'a Observation,
    desired: Option<&StatefulSet>,
) -> Result<Option<RolloutVictim<'a>>, String> {
    let Some(desired) = desired else {
        return Ok(None);
    };
    if obs.config.is_none() {
        return Err("waiting for a trustworthy ensemble configuration".into());
    }
    let revision = template_annotation(desired, REVISION_ANNOTATION);
    let allow_downtime = allow_downtime_restart(cluster);
    let quorum = quorum(obs.voting_size());
    let ready = obs.ready_voting();
    let limit = desired
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(-1);

    if let Some(pod) = safe_stale_pod(
        obs,
        revision,
        cluster.status.pending_join,
        allow_downtime,
        limit,
    ) {
        if ready < quorum && !allow_downtime {
            return Err(format!(
                "waiting for quorum or {ALLOW_DOWNTIME_RESTART_ANNOTATION}=\"true\" before restarting {}",
                pod_name(pod)
            ));
        }
        return Ok(Some(RolloutVictim {
            pod,
            bypass_pdb: true,
        }));
    }

    let bypass_pdb = ready - 1 < quorum;
    if bypass_pdb {
        if !allow_downtime {
            return Err(format!(
                "waiting for quorum headroom: {ready} ready, {} required",
                quorum + 1
            ));
        }
    } else {
        if obs.leader_pod().is_empty() {
            return Err("waiting for a leader before restarting members".into());
        }
        if let Some(pod) = obs
            .pods
            .iter()
            .find(|pod| obs.voting_member(pod_id(pod_name(pod))) && !obs.serving_voter(pod))
        {
            return Err(format!("waiting for voting pod {} to sync", pod_name(pod)));
        }
    }

    let candidates = || {
        obs.pods.iter().filter(|pod| {
            pod.metadata.deletion_timestamp.is_none()
                && within_limit(pod, limit)
                && obs.voting_member(pod_id(pod_name(pod)))
        })
    };
    let mut leader = None;
    for pod in candidates() {
        if !obs.serving_voter(pod) || annotation(&pod.metadata, REVISION_ANNOTATION) == revision {
            continue;
        }
        match obs.role_of(pod_name(pod)) {
            "follower" => return Ok(Some(RolloutVictim { pod, bypass_pdb })),
            "leader" if leader.is_none() => leader = Some(pod),
            _ => {}
        }
    }
    if let Some(pod) = leader {
        return Ok(Some(RolloutVictim { pod, bypass_pdb }));
    }
    if let Some(pod) = candidates().find(|pod| {
        !obs.serving_voter(pod) || annotation(&pod.metadata, REVISION_ANNOTATION) != revision
    }) {
        return Err(format!(
            "waiting for voting pod {} to sync or become restartable",
            pod_name(pod)
        ));
    }
    Ok(None)
}

/// Runs after publishing the resource bundle. The gate can inhibit forced restart.
pub fn plan_rollout(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    plan: &mut Plan,
    desired: &StatefulSet,
    domain: &str,
    membership_gate_deferred: bool,
) {
    if !membership_gate_deferred
        && can_force_rollout(
            cluster,
            obs,
            plan,
            domain,
            template_annotation(desired, REVISION_ANNOTATION),
        )
    {
        plan.action = Action::Rollout;
    }
    if plan.action == Action::None
        && !cluster.spec.operation.stopped
        && obs.stateful_set.is_some()
        && obs.stateful_replicas() == plan.replicas
        && obs
            .config
            .as_ref()
            .is_some_and(|config| config.members.len() as i32 == obs.stateful_replicas())
        && !membership_operation_active(&cluster.status.operation)
        && needs_rollout(obs, desired)
    {
        plan.action = Action::Rollout;
    }
}

pub fn plan_hash(
    cluster: &ZookeeperCluster,
    desired: Option<&StatefulSet>,
    config_hash: &str,
) -> String {
    let Some(desired) = desired else {
        return String::new();
    };
    let uid = cluster.metadata.uid.as_deref().unwrap_or_default();
    let generation = cluster.metadata.generation.unwrap_or_default();
    let revision = template_annotation(desired, REVISION_ANNOTATION);
    short_hash(format!("{uid}:{generation}:{revision}:{config_hash}").as_bytes())
}

pub fn approval_required(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    desired: &StatefulSet,
    config_hash: &str,
) -> Option<String> {
    let current = obs.stateful_set.as_ref()?;
    if obs.stateful_replicas() <= 0
        || cluster.spec.upgrade.strategy != "Manual"
        || template_annotation(current, REVISION_ANNOTATION)
            == template_annotation(desired, REVISION_ANNOTATION)
    {
        return None;
    }
    let hash = plan_hash(cluster, Some(desired), config_hash);
    (annotation(&cluster.metadata, APPROVE_UPGRADE_ANNOTATION) != hash).then_some(hash)
}
