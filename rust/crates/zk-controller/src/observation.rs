use ensemble_config::Config;
use k8s_openapi::api::{apps::v1::StatefulSet, core::v1::Pod};
use zk_api::ZookeeperCluster;

use crate::ZOOKEEPER_CONTAINER_NAME;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeMember {
    pub id: i32,
    pub pod_name: String,
    pub pod_ip: String,
    pub role: String,
    pub reachable: bool,
    pub synced: bool,
    pub voting: Option<bool>,
    pub leader_id: i32,
    pub epoch: i64,
}

#[derive(Debug, Default)]
pub struct Observation {
    pub stateful_set: Option<StatefulSet>,
    /// Pods controlled by the current StatefulSet, in ordinal order.
    pub pods: Vec<Pod>,
    pub config: Option<Config>,
    pub members: Vec<RuntimeMember>,
    pub unowned_pods: i32,
    pub client_tls_ca_hash: String,
    pub external_client: String,
}

impl Observation {
    pub fn stateful_replicas(&self) -> i32 {
        self.stateful_set
            .as_ref()
            .and_then(|set| set.spec.as_ref()?.replicas)
            .unwrap_or_default()
    }

    pub fn observed_replicas(&self) -> i32 {
        if let Some(set) = &self.stateful_set {
            if let Some(status) = &set.status
                && status.replicas > 0
            {
                return status.replicas;
            }
            if let Some(replicas) = set.spec.as_ref().and_then(|spec| spec.replicas) {
                return replicas;
            }
        }
        self.pods.len() as i32
    }

    pub fn has_excess_pods(&self, replicas: i32) -> bool {
        self.pods.iter().any(|pod| pod_id(pod_name(pod)) > replicas)
    }

    pub fn status_by_pod(&self, name: &str) -> Option<&RuntimeMember> {
        self.members.iter().find(|member| member.pod_name == name)
    }

    pub fn serving_member(&self, pod: &Pod) -> bool {
        is_pod_ready(pod)
            && self.status_by_pod(pod_name(pod)).is_some_and(|status| {
                status.id == pod_id(pod_name(pod))
                    && status.reachable
                    && status.synced
                    && matches!(status.role.as_str(), "leader" | "follower")
            })
    }

    pub fn serving_voter(&self, pod: &Pod) -> bool {
        self.serving_member(pod)
            && self
                .status_by_pod(pod_name(pod))
                .and_then(|status| status.voting)
                != Some(false)
    }

    pub fn synchronized_with(&self, pod: &Pod, leader: &str) -> bool {
        if !self.serving_member(pod) {
            return false;
        }
        self.status_by_pod(pod_name(pod))
            .zip(self.status_by_pod(leader))
            .is_some_and(|(member, leader)| {
                member.epoch == leader.epoch
                    && (member.leader_id == 0 || member.leader_id == leader.id)
            })
    }

    pub fn voting_member(&self, id: i32) -> bool {
        self.config.as_ref().is_some_and(|config| {
            config.members.iter().any(|member| {
                member.id == id && matches!(member.role.as_slice(), b"" | b"participant")
            })
        })
    }

    pub fn voting_size(&self) -> i32 {
        self.config.as_ref().map_or(0, |config| {
            config
                .members
                .iter()
                .filter(|member| matches!(member.role.as_slice(), b"" | b"participant"))
                .count() as i32
        })
    }

    pub fn role_of(&self, name: &str) -> &str {
        self.status_by_pod(name)
            .map(|status| status.role.as_str())
            .filter(|role| !role.is_empty())
            .unwrap_or("unknown")
    }

    pub fn leader_pod(&self) -> &str {
        let mut leaders = self.pods.iter().filter(|pod| {
            self.voting_member(pod_id(pod_name(pod)))
                && self.serving_voter(pod)
                && self.role_of(pod_name(pod)) == "leader"
        });
        match (leaders.next(), leaders.next()) {
            (Some(leader), None) => pod_name(leader),
            _ => "",
        }
    }

    pub fn ready_count(&self) -> i32 {
        self.pods.iter().filter(|pod| is_pod_ready(pod)).count() as i32
    }

    pub fn ready_voting(&self) -> i32 {
        if self.config.is_none() {
            return 0;
        }
        let leader = self.leader_pod();
        self.pods
            .iter()
            .filter(|pod| {
                self.voting_member(pod_id(pod_name(pod)))
                    && self.serving_voter(pod)
                    && self.synchronized_with(pod, leader)
            })
            .count() as i32
    }

    pub fn available(&self) -> bool {
        self.config
            .as_ref()
            .is_some_and(|config| !config.members.is_empty())
            && !self.leader_pod().is_empty()
            && self.ready_voting() >= quorum(self.voting_size())
    }

    pub fn quorum_of(&self, cluster: &ZookeeperCluster) -> i32 {
        if self
            .config
            .as_ref()
            .is_some_and(|config| !config.members.is_empty())
        {
            quorum(self.voting_size())
        } else {
            quorum(cluster.spec.replicas)
        }
    }
}

pub fn quorum(replicas: i32) -> i32 {
    if replicas <= 0 { 0 } else { replicas / 2 + 1 }
}

pub fn pod_name(pod: &Pod) -> &str {
    pod.metadata.name.as_deref().unwrap_or_default()
}

pub fn pod_ordinal(name: &str) -> i32 {
    name.rsplit_once('-')
        .and_then(|(_, ordinal)| ordinal.parse().ok())
        .unwrap_or(1 << 30)
}

pub fn pod_id(name: &str) -> i32 {
    pod_ordinal(name).wrapping_add(1)
}

pub fn is_pod_ready(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
            .and_then(|conditions| {
                conditions
                    .iter()
                    .find(|condition| condition.type_ == "Ready")
            })
            .is_some_and(|condition| condition.status == "True")
}

/// Uses the probe shipped in the running Pod to choose AdminServer versus 4lw.
pub fn pod_admin_port(pod: &Pod) -> Option<i32> {
    for container in &pod.spec.as_ref()?.containers {
        if container.name != ZOOKEEPER_CONTAINER_NAME {
            continue;
        }
        let Some(exec) = container
            .readiness_probe
            .as_ref()
            .and_then(|probe| probe.exec.as_ref())
        else {
            continue;
        };
        let command = exec.command.as_deref().unwrap_or_default();
        if !command.join(" ").contains("/commands/srvr") {
            return Some(0);
        }
        if let Some(port) = container
            .ports
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|port| port.name.as_deref() == Some("admin"))
        {
            return Some(port.container_port);
        }
    }
    None
}
