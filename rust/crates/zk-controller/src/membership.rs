use ensemble_config::Member;
use zk_api::{OperationStatus, ZookeeperCluster, ZookeeperClusterStatus};
use zk_build::{ensemble_member, render_dynamic_seed, seed_members};

use crate::{
    Observation, allow_downtime_restart, operation_active, pod_id, pod_name, quorum, safe_stale_pod,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    None,
    Bootstrap,
    Wait(String),
    Resize,
    Shrink,
    SaveJoin,
    ClearJoin,
    SaveRecovery,
    ClearRecovery,
    AddMember(Member),
    RemoveMember(i32),
    Rollout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub action: Action,
    pub replicas: i32,
}

impl Plan {
    fn new(action: Action, replicas: i32) -> Self {
        Self { action, replicas }
    }

    /// The caller persists this status with the observed resourceVersion and returns.
    pub fn checkpoint(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
    ) -> Option<ZookeeperClusterStatus> {
        let mut status = cluster.status.clone();
        match self.action {
            Action::SaveJoin => status.pending_join = self.replicas.wrapping_add(1),
            Action::ClearJoin => status.pending_join = 0,
            Action::SaveRecovery => {
                status.recovery_replicas = self.replicas;
                status.recovery_version = config_version(obs.config.as_ref()?.version);
            }
            Action::ClearRecovery => {
                status.recovery_replicas = 0;
                status.recovery_version.clear();
            }
            _ => return None,
        }
        Some(status)
    }

    pub fn needs_disruption_gate(&self, cluster: &ZookeeperCluster, obs: &Observation) -> bool {
        obs.stateful_replicas() > 0
            && !cluster.spec.operation.stopped
            && matches!(
                self.action,
                Action::Resize | Action::Shrink | Action::AddMember(_) | Action::RemoveMember(_)
            )
    }

    /// The bundle can tighten the PDB this round. Its replica count must stay
    /// at the observed value until the disruption controller confirms the gate.
    pub fn defer_until_disruptions_blocked(
        &mut self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        blocked: bool,
    ) -> bool {
        if blocked || !self.needs_disruption_gate(cluster, obs) {
            return false;
        }
        *self = Self::new(
            Action::Wait("waiting for the disruption budget to block concurrent evictions".into()),
            obs.stateful_replicas(),
        );
        true
    }
}

pub fn plan_membership(cluster: &ZookeeperCluster, obs: &Observation, domain: &str) -> Plan {
    let current = obs.stateful_replicas();
    let spec = cluster.spec.replicas;
    let stopped = cluster.spec.operation.stopped;
    let status = &cluster.status;
    let wait = |message: &str| Plan::new(Action::Wait(message.into()), current);
    let resize = |replicas| Plan::new(Action::Resize, replicas);

    if obs.stateful_set.is_none() || current == 0 {
        if stopped {
            return Plan::new(Action::None, 0);
        }
        if status.recovery_replicas != 0 {
            return resize(status.recovery_replicas);
        }
        if obs.stateful_set.is_none() {
            return Plan::new(Action::Bootstrap, spec);
        }
        return wait("stopped cluster has no recorded recovery membership");
    }
    let Some(config) = &obs.config else {
        return wait("waiting for a trustworthy ensemble configuration");
    };
    if !expected_membership(cluster, obs, domain) {
        return wait("committed ZooKeeper membership does not match StatefulSet identities");
    }
    let count = config.members.len() as i32;
    let all_serving = obs.ready_voting() == count && !obs.leader_pod().is_empty();

    if status.recovery_replicas != 0 && !stopped {
        if !recovery_satisfied(cluster, obs) {
            return wait("waiting for the recorded recovery membership to form");
        }
        return Plan::new(Action::ClearRecovery, current);
    }

    let id = status.pending_join;
    if id != 0 {
        if (id > count && id > spec) || (id == count && current == count && all_serving) {
            return Plan::new(Action::ClearJoin, current);
        }
        if id == count.wrapping_add(1) && all_serving {
            if current == count {
                return resize(id);
            }
            if current == id
                && obs.pods.iter().any(|pod| {
                    pod_id(pod_name(pod)) == id && obs.synchronized_with(pod, obs.leader_pod())
                })
            {
                return Plan::new(
                    Action::AddMember(ensemble_member(cluster, domain, id)),
                    current,
                );
            }
        }
        return wait(&format!("waiting for joining member {id} to synchronize"));
    }

    if count == current.wrapping_sub(1) && all_serving {
        return Plan::new(Action::Shrink, count);
    }
    if count != current {
        return wait("waiting for the current membership transition to complete");
    }
    if obs.has_excess_pods(current) {
        return wait("waiting for the removed Pod to exit");
    }
    if stopped {
        if status.recovery_replicas == current
            && status
                .recovery_version
                .eq_ignore_ascii_case(&config_version(config.version))
        {
            return resize(0);
        }
        if !obs.available() {
            return wait(
                "waiting for a leader and voting quorum before recording recovery membership",
            );
        }
        return Plan::new(Action::SaveRecovery, current);
    }
    if !all_serving {
        return wait("waiting for all committed voters to synchronize");
    }
    let action = match current.cmp(&spec) {
        std::cmp::Ordering::Less => Action::SaveJoin,
        std::cmp::Ordering::Greater => Action::RemoveMember(current),
        std::cmp::Ordering::Equal => Action::None,
    };
    Plan::new(action, current)
}

pub fn should_prioritize_membership(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    plan: &Plan,
) -> bool {
    cluster.status.operation.phase != "WaitingForApproval"
        && obs.config.is_some()
        && (plan.action == Action::SaveJoin
            || plan.action == Action::Resize && plan.replicas > obs.stateful_replicas())
        && obs.ready_voting() - 1 < quorum(obs.voting_size())
}

/// Returns whether a requested membership step was deferred for an active upgrade.
pub fn defer_membership(cluster: &ZookeeperCluster, obs: &Observation, plan: &mut Plan) -> bool {
    let operation = &cluster.status.operation;
    if operation.type_ == "Upgrade"
        && operation_active(operation)
        && matches!(
            plan.action,
            Action::SaveJoin
                | Action::Resize
                | Action::Shrink
                | Action::AddMember(_)
                | Action::RemoveMember(_)
        )
        && !should_prioritize_membership(cluster, obs, plan)
    {
        *plan = Plan::new(Action::None, obs.stateful_replicas());
        return true;
    }
    false
}

pub fn membership_operation_active(operation: &OperationStatus) -> bool {
    operation_active(operation) && matches!(operation.type_.as_str(), "ScaleUp" | "ScaleDown")
}

pub fn expected_membership(cluster: &ZookeeperCluster, obs: &Observation, domain: &str) -> bool {
    let Some(config) = &obs.config else {
        return false;
    };
    config.members.iter().enumerate().all(|(i, actual)| {
        let want = ensemble_member(cluster, domain, (i as i32).wrapping_add(1));
        actual.id == want.id
            && actual
                .host
                .strip_suffix(b".")
                .unwrap_or(&actual.host)
                .eq_ignore_ascii_case(&want.host)
            && actual.role == want.role
            && actual.quorum_port == want.quorum_port
            && actual.election_port == want.election_port
            && actual.client_port == want.client_port
            && actual.client_host == want.client_host
    })
}

pub fn recovery_satisfied(cluster: &ZookeeperCluster, obs: &Observation) -> bool {
    let replicas = cluster.status.recovery_replicas;
    replicas != 0
        && obs.config.as_ref().is_some_and(|config| {
            config.members.len() as i32 == replicas
                && cluster
                    .status
                    .recovery_version
                    .eq_ignore_ascii_case(&config_version(config.version))
                && obs.ready_voting() == replicas
                && !obs.leader_pod().is_empty()
        })
}

pub fn seed(cluster: &ZookeeperCluster, obs: &Observation, domain: &str) -> Vec<Member> {
    if let Some(config) = &obs.config {
        return config.members.clone();
    }
    let current = obs.stateful_replicas();
    let replicas = if current == 0 {
        cluster.status.recovery_replicas
    } else {
        current
    };
    if obs.stateful_set.is_none() && replicas == 0 {
        return seed_members(cluster, domain);
    }
    (1..=replicas)
        .map(|id| ensemble_member(cluster, domain, id))
        .collect()
}

pub struct JoinSeed {
    pub id: i32,
    pub version: String,
    pub data: Vec<u8>,
}

pub fn join_seed(cluster: &ZookeeperCluster, obs: &Observation, domain: &str) -> Option<JoinSeed> {
    let config = obs.config.as_ref()?;
    let id = cluster.status.pending_join;
    if id == 0 || obs.voting_member(id) {
        return None;
    }
    let mut members = config.members.clone();
    members.push(ensemble_member(cluster, domain, id));
    Some(JoinSeed {
        id,
        version: config_version(config.version),
        data: render_dynamic_seed(&members),
    })
}

pub fn disruption_floor(cluster: &ZookeeperCluster, obs: &Observation, desired: i32) -> i32 {
    if obs.stateful_set.is_none() {
        return quorum(cluster.spec.replicas);
    }
    let current = obs.stateful_replicas();
    let pods = obs.pods.len() as i32;
    let voting = obs.voting_size();
    if obs.config.is_none()
        || current != desired
        || voting != current
        || obs.has_excess_pods(current)
    {
        return current
            .max(pods)
            .max(quorum(voting))
            .wrapping_add(obs.unowned_pods);
    }
    let headroom = obs.ready_voting() - quorum(voting);
    if headroom < 0 {
        return current
            .max(pods)
            .wrapping_add(obs.unowned_pods)
            .wrapping_add(1);
    }
    obs.ready_count()
        .wrapping_add(obs.unowned_pods)
        .wrapping_sub(headroom)
}

pub fn can_force_rollout(
    cluster: &ZookeeperCluster,
    obs: &Observation,
    plan: &Plan,
    domain: &str,
    desired_revision: &str,
) -> bool {
    !cluster.spec.operation.stopped
        && matches!(plan.action, Action::Wait(_))
        && obs.config.is_some()
        && obs.stateful_set.is_some()
        && cluster.status.recovery_replicas == 0
        && expected_membership(cluster, obs, domain)
        && !obs.has_excess_pods(obs.stateful_replicas())
        && safe_stale_pod(
            obs,
            desired_revision,
            cluster.status.pending_join,
            allow_downtime_restart(cluster),
            obs.stateful_replicas(),
        )
        .is_some()
}

/// ZooKeeper versions are signed Go int64s formatted in base 16.
pub fn config_version(version: i64) -> String {
    if version < 0 {
        format!("-{:x}", version.unsigned_abs())
    } else {
        format!("{version:x}")
    }
}
