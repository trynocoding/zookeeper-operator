use std::time::Duration;

use k8s_openapi::{
    Resource,
    api::core::v1::{Event, EventSource, ObjectReference},
    apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time},
    jiff::Timestamp,
};
use kube::api::PostParams;
use zk_api::{OperationStatus, ZookeeperCluster};
use zk_build::{BuildInput, REVISION_ANNOTATION, Resources, build_resources};
use zk_controller::{
    APPROVE_UPGRADE_ANNOTATION, Action, Observation, ReconcileEntry, approval_required,
    choose_rollout_victim, completed_operation, compute_status, defer_membership, disruption_floor,
    failed_operation, join_seed, operation_active, paused_status, plan_membership, plan_rollout,
    pod_name, reconcile_entry, revision_has_serving_voter, rollout_progress, seed,
    settle_operation, start_operation, template_annotation, wait_operation,
};
use zk_ensemble::Client;
use zk_kubernetes::{EvictionOutcome, FinalizeOutcome, Kubernetes};

use crate::observe::observe;

const FAST: Duration = Duration::from_secs(2);
const NORMAL: Duration = Duration::from_secs(10);
const PROGRESS: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Kube(#[from] zk_kubernetes::Error),
    #[error("{0}")]
    Policy(String),
}

pub(crate) fn api_message(error: &kube::Error) -> String {
    match error {
        kube::Error::Api(status) => status.message.clone(),
        _ => error.to_string(),
    }
}

type Schedule = Result<Option<Duration>, Error>;

#[derive(Clone)]
pub struct Reconciler {
    pub kube: Kubernetes,
    pub domain: String,
}

impl Reconciler {
    pub async fn reconcile(&self, cluster: &ZookeeperCluster) -> Schedule {
        match reconcile_entry(cluster) {
            ReconcileEntry::Finalize => self.finalize(cluster).await,
            ReconcileEntry::EnsureFinalizer => {
                self.kube.ensure_finalizer(cluster).await?;
                Ok(Some(Duration::ZERO))
            }
            ReconcileEntry::Pause => {
                let status = paused_status(cluster, &now());
                self.kube.persist_status(cluster, &status, false).await?;
                Ok(None)
            }
            ReconcileEntry::Reconcile => self.reconcile_active(cluster).await,
        }
    }

    async fn finalize(&self, cluster: &ZookeeperCluster) -> Schedule {
        match self.kube.finalize_resources(cluster).await? {
            FinalizeOutcome::Wait => return Ok(Some(FAST)),
            FinalizeOutcome::Done => {}
            FinalizeOutcome::Cleaned {
                retained,
                unverified,
            } => {
                if unverified > 0 {
                    self.event(
                        cluster,
                        true,
                        "UnverifiedPVCsRetained",
                        format!("retained {unverified} PVCs without a verified cluster UID"),
                    )
                    .await;
                }
                if retained > 0 {
                    self.event(
                        cluster,
                        false,
                        "PVCsRetained",
                        format!("retained {retained} PVCs according to storage reclaimPolicy"),
                    )
                    .await;
                }
                self.kube.finish_finalization(cluster).await?;
            }
        }
        Ok(None)
    }

    async fn reconcile_active(&self, cluster: &ZookeeperCluster) -> Schedule {
        let credential = match self.kube.ensure_credential(cluster).await {
            Ok(credential) => credential,
            Err(error) => {
                return self
                    .fail(cluster, &Observation::default(), error.into())
                    .await;
            }
        };
        let (mut obs, session) = match observe(&self.kube, cluster, &credential, &self.domain).await
        {
            Ok(observed) => observed,
            Err(error) => return self.fail(cluster, &Observation::default(), error).await,
        };
        let current = obs.stateful_replicas();
        let stopped = cluster.spec.operation.stopped;
        let prior = cluster.status.operation.clone();
        let mut plan = plan_membership(cluster, &obs, &self.domain);
        if !stopped
            && (obs.stateful_set.is_none() || current == 0 || cluster.status.recovery_replicas != 0)
            && let Err(error) = self.kube.bootstrap_claims(cluster).await
        {
            return self.fail(cluster, &obs, error.into()).await;
        }
        let membership_deferred = defer_membership(cluster, &obs, &mut plan);
        if obs.stateful_set.is_none() && stopped {
            let op = completed_operation(prior, "cluster is stopped".into(), &now());
            return self.status(cluster, &obs, None, op, None).await;
        }
        if let Some(checkpoint) = plan.checkpoint(cluster, &obs) {
            self.kube.persist_status(cluster, &checkpoint, true).await?;
            return Ok(Some(FAST));
        }

        let seed = seed(cluster, &obs, &self.domain);
        let floor_desired = if membership_deferred {
            current
        } else {
            cluster.spec.replicas
        };
        let floor = disruption_floor(cluster, &obs, floor_desired);
        let jaas = match self.kube.ensure_server_jaas(cluster, &credential).await {
            Ok(name) => name.unwrap_or_default(),
            Err(error) => {
                let mut message = error.to_string();
                if current > 0
                    && let Err(budget) = self.kube.tighten_disruption_budget(cluster, floor).await
                {
                    message.push('\n');
                    message.push_str(&budget.to_string());
                }
                return self.fail(cluster, &obs, Error::Policy(message)).await;
            }
        };
        let digest = credential.digest();
        let mut resources = match build_resources(&BuildInput {
            cluster,
            seed: &seed,
            cluster_domain: &self.domain,
            super_user_digest: &String::from_utf8_lossy(&digest),
            jaas_secret_name: &jaas,
            jaas_admin_hash: &credential.hash(),
            client_tls_ca_hash: &obs.client_tls_ca_hash,
            external_client: &obs.external_client,
            replicas: plan.replicas,
            disruption_floor: floor,
        }) {
            Ok(resources) => resources,
            Err(error) => {
                self.event(cluster, true, "InvalidConfiguration", error.to_string())
                    .await;
                return self
                    .fail(
                        cluster,
                        &obs,
                        Error::Policy(format!("building resources: {error}")),
                    )
                    .await;
            }
        };
        if let Some(join) = join_seed(cluster, &obs, &self.domain) {
            resources
                .dynamic
                .data
                .get_or_insert_with(Default::default)
                .extend([
                    (
                        "zoo.cfg.dynamic.join".into(),
                        String::from_utf8_lossy(&join.data).into_owned(),
                    ),
                    ("join-id".into(), join.id.to_string()),
                    ("join-version".into(), join.version),
                ]);
        }
        let revision = template_annotation(&resources.stateful_set, REVISION_ANNOTATION);
        let publish_static = match &obs.stateful_set {
            Some(running)
                if stopped
                    || (plan.action != Action::None
                        && !revision_has_serving_voter(&obs, revision)) =>
            {
                match self
                    .kube
                    .keep_running_revision(cluster, running, &mut resources, plan.replicas == 0)
                    .await
                {
                    Ok(publish) => publish,
                    Err(error) => return self.fail(cluster, &obs, error.into()).await,
                }
            }
            _ => true,
        };
        let mut gate_deferred = false;
        if plan.needs_disruption_gate(cluster, &obs) {
            let blocked = match self.kube.disruptions_blocked(cluster, &resources.pdb).await {
                Ok(blocked) => blocked,
                Err(error) => return self.fail(cluster, &obs, error.into()).await,
            };
            gate_deferred = plan.defer_until_disruptions_blocked(cluster, &obs, blocked);
            if gate_deferred && let Some(spec) = resources.stateful_set.spec.as_mut() {
                spec.replicas = Some(plan.replicas);
            }
        }
        if plan.action == Action::Shrink {
            let Some((session, config)) = session.as_ref().zip(obs.config.as_ref()) else {
                return self
                    .fail(
                        cluster,
                        &obs,
                        Error::Policy(
                            "cannot confirm the removed configuration: ensemble is unreachable"
                                .into(),
                        ),
                    )
                    .await;
            };
            if let Err(error) = session.confirm_config(config.version).await {
                if error.needs_reobservation() {
                    let op = start_operation(
                        prior,
                        "ScaleDown",
                        "Reconfiguring",
                        "waiting for the removed configuration to be confirmed".into(),
                        &now(),
                    );
                    return self
                        .status(cluster, &obs, Some(&resources), op, Some(FAST))
                        .await;
                }
                return self
                    .fail(
                        cluster,
                        &obs,
                        Error::Policy(format!(
                            "waiting for removed member configuration to commit: {error}"
                        )),
                    )
                    .await;
            }
        }
        if let Some(hash) = approval_required(
            cluster,
            &obs,
            &resources.stateful_set,
            &resources.config_hash,
        ) {
            let mut op = start_operation(
                prior,
                "Upgrade",
                "WaitingForApproval",
                format!(
                    "manual upgrade waiting for annotation {APPROVE_UPGRADE_ANNOTATION}={hash}"
                ),
                &now(),
            );
            op.plan_hash = hash;
            return self
                .status(cluster, &obs, Some(&resources), op, Some(NORMAL))
                .await;
        }
        if let Some(running) = &obs.stateful_set
            && cluster.status.recovery_replicas == 0
            && !stopped
            && plan.replicas > current
            && let Err(error) = self
                .kube
                .scale_up_claims(cluster, running, current, plan.replicas)
                .await
        {
            return self.fail(cluster, &obs, error.into()).await;
        }
        if let Err(error) = self.kube.publish(cluster, &resources, publish_static).await {
            return self.fail(cluster, &obs, error.into()).await;
        }
        plan_rollout(
            cluster,
            &obs,
            &mut plan,
            &resources.stateful_set,
            &self.domain,
            gate_deferred,
        );

        let (op, after) = match plan.action {
            Action::Wait(message) => (wait_operation(prior, message, &now()), Some(NORMAL)),
            Action::Resize | Action::Shrink => {
                let kind = if plan.action == Action::Resize {
                    "ScaleUp"
                } else {
                    "ScaleDown"
                };
                let op = start_operation(
                    prior,
                    kind,
                    "Scaling",
                    format!(
                        "waiting for StatefulSet to reach {} replicas",
                        plan.replicas
                    ),
                    &now(),
                );
                (op, Some(FAST))
            }
            Action::Bootstrap => (
                start_operation(
                    prior,
                    "None",
                    "Scaling",
                    "waiting for the ensemble to bootstrap".into(),
                    &now(),
                ),
                Some(PROGRESS),
            ),
            Action::AddMember(_) | Action::RemoveMember(_) => {
                return self
                    .change_membership(cluster, &mut obs, &resources, session.as_ref(), plan.action)
                    .await;
            }
            Action::Rollout => return self.roll(cluster, &obs, &resources).await,
            _ => {
                self.settle(cluster, &obs, &resources, membership_deferred)
                    .await
            }
        };
        self.status(cluster, &obs, Some(&resources), op, after)
            .await
    }

    async fn change_membership(
        &self,
        cluster: &ZookeeperCluster,
        obs: &mut Observation,
        resources: &Resources,
        session: Option<&Client>,
        action: Action,
    ) -> Schedule {
        let (id, member, verb, kind, message) = match &action {
            Action::AddMember(member) => (
                member.id,
                Some(member),
                "add",
                "ScaleUp",
                format!(
                    "adding member {} ({})",
                    member.id,
                    String::from_utf8_lossy(&member.host)
                ),
            ),
            Action::RemoveMember(id) => (
                *id,
                None,
                "remove",
                "ScaleDown",
                format!("removing member {id}"),
            ),
            _ => unreachable!("only membership actions execute a ZooKeeper reconfiguration"),
        };
        let Some((session, config)) = session.zip(obs.config.as_ref()) else {
            return self
                .fail(
                    cluster,
                    obs,
                    Error::Policy(format!("cannot {verb} member: ensemble is unreachable")),
                )
                .await;
        };
        let mut op = start_operation(
            cluster.status.operation.clone(),
            kind,
            "Reconfiguring",
            message,
            &now(),
        );
        let result = if let Some(member) = member {
            session.add_member(member, config.version).await
        } else {
            session.remove_member(id, config.version).await
        };
        let activity = if member.is_some() {
            "adding"
        } else {
            "removing"
        };
        match result {
            Ok(()) => {
                let (reason, past, awaiting) = if member.is_some() {
                    ("MemberAdded", "added", "waiting for committed membership")
                } else {
                    ("MemberRemoved", "removed", "scaling StatefulSet")
                };
                self.event(
                    cluster,
                    false,
                    reason,
                    format!("{past} ZooKeeper member {id}"),
                )
                .await;
                if let Ok(config) = session.config().await {
                    obs.config = Some(config);
                }
                op.message = format!("member {id} {past}; {awaiting}");
            }
            Err(error) if error.needs_reobservation() => {
                op.message = format!("configuration changed while {activity} member; re-observing");
            }
            Err(error) => {
                self.event(
                    cluster,
                    true,
                    "ReconfigFailed",
                    format!("{verb} member {id}: {error}"),
                )
                .await;
                return self
                    .fail_status(
                        cluster,
                        obs,
                        Some(resources),
                        op,
                        Error::Policy(format!("{activity} member {id}: {error}")),
                    )
                    .await;
            }
        }
        self.status(cluster, obs, Some(resources), op, Some(FAST))
            .await
    }

    async fn roll(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: &Resources,
    ) -> Schedule {
        let prior = cluster.status.operation.clone();
        let victim = match choose_rollout_victim(cluster, obs, Some(&resources.stateful_set)) {
            Ok(Some(victim)) => victim,
            Ok(None) => {
                let op = completed_operation(
                    prior,
                    "all pods are at the desired revision".into(),
                    &now(),
                );
                return self
                    .status(cluster, obs, Some(resources), op, Some(NORMAL))
                    .await;
            }
            Err(reason) => {
                let op = start_operation(prior, "Upgrade", "Rolling", reason, &now());
                return self
                    .status(cluster, obs, Some(resources), op, Some(NORMAL))
                    .await;
            }
        };
        let (total, updated) = rollout_progress(obs, &resources.stateful_set);
        let pod = pod_name(victim.pod);
        let mut op = start_operation(
            prior,
            "Upgrade",
            "Rolling",
            format!("restarting pod {pod}"),
            &now(),
        );
        op.progress = format!("{updated}/{total}");
        let after = match self.kube.restart_pod(victim.pod, victim.bypass_pdb).await {
            Ok(EvictionOutcome::BudgetBlocked) => {
                op.message =
                    format!("waiting for the disruption budget to allow eviction of {pod}");
                NORMAL
            }
            Ok(EvictionOutcome::PodMissing) => FAST,
            Ok(EvictionOutcome::Evicted) => {
                if victim.bypass_pdb {
                    self.event(
                        cluster,
                        true,
                        "PodDirectRestart",
                        format!("deleted ZooKeeper pod {pod} directly (PDB bypass)"),
                    )
                    .await;
                }
                self.event(
                    cluster,
                    false,
                    "PodRestarted",
                    format!("restarted ZooKeeper pod {pod}"),
                )
                .await;
                PROGRESS
            }
            Err(error) => {
                let verb = if victim.bypass_pdb {
                    "deleting"
                } else {
                    "evicting"
                };
                return self
                    .fail_status(
                        cluster,
                        obs,
                        Some(resources),
                        op,
                        Error::Policy(format!("{verb} pod {pod}: {error}")),
                    )
                    .await;
            }
        };
        self.status(cluster, obs, Some(resources), op, Some(after))
            .await
    }

    async fn settle(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: &Resources,
        membership_deferred: bool,
    ) -> (OperationStatus, Option<Duration>) {
        let mut op = cluster.status.operation.clone();
        let active = operation_active(&op);
        if cluster.spec.operation.stopped {
            if obs.stateful_replicas() != 0 || !obs.pods.is_empty() {
                let op =
                    start_operation(op, "None", "Scaling", "scaling down to zero".into(), &now());
                return (op, Some(PROGRESS));
            }
            op = settle_operation(op, &now());
            if active {
                op.message = "cluster is stopped".into();
            }
            return (op, None);
        }
        if obs.config.is_none() && obs.stateful_set.is_some() {
            let op = start_operation(
                op,
                "None",
                "Scaling",
                "waiting for a trustworthy ensemble configuration".into(),
                &now(),
            );
            return (op, Some(NORMAL));
        }
        if active {
            if op.type_ == "Upgrade" {
                let (total, _) = rollout_progress(obs, &resources.stateful_set);
                if total > 0 {
                    op.progress = format!("{total}/{total}");
                }
            }
            op.message = if membership_deferred {
                "membership change pending; operation settled"
            } else {
                "cluster is stable"
            }
            .into();
        }
        op = settle_operation(op, &now());
        if active && op.phase == "Completed" {
            self.event(cluster, false, "OperationCompleted", op.message.clone())
                .await;
        }
        (op, (!obs.available()).then_some(NORMAL))
    }

    async fn status(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: Option<&Resources>,
        op: OperationStatus,
        after: Option<Duration>,
    ) -> Schedule {
        let desired = compute_status(
            cluster,
            obs,
            resources.map(Into::into),
            op,
            &self.domain,
            &now(),
        );
        if cluster.status != desired {
            self.kube.persist_status(cluster, &desired, true).await?;
        }
        Ok(after)
    }

    async fn fail(&self, cluster: &ZookeeperCluster, obs: &Observation, error: Error) -> Schedule {
        self.fail_status(cluster, obs, None, cluster.status.operation.clone(), error)
            .await
    }

    async fn fail_status(
        &self,
        cluster: &ZookeeperCluster,
        obs: &Observation,
        resources: Option<&Resources>,
        op: OperationStatus,
        error: Error,
    ) -> Schedule {
        let op = failed_operation(op, error.to_string(), &now());
        self.status(cluster, obs, resources, op, None).await?;
        Err(error)
    }

    async fn event(
        &self,
        cluster: &ZookeeperCluster,
        warning: bool,
        reason: &str,
        message: String,
    ) {
        let name = cluster.metadata.name.as_deref().unwrap_or_default();
        let ns = cluster.metadata.namespace.as_deref().unwrap_or_default();
        let time = now();
        let event = Event {
            metadata: ObjectMeta {
                generate_name: Some(format!("{name}.")),
                namespace: Some(ns.into()),
                ..Default::default()
            },
            involved_object: ObjectReference {
                api_version: Some(ZookeeperCluster::API_VERSION.into()),
                kind: Some(ZookeeperCluster::KIND.into()),
                name: Some(name.into()),
                namespace: Some(ns.into()),
                uid: cluster.metadata.uid.clone(),
                resource_version: cluster.metadata.resource_version.clone(),
                ..Default::default()
            },
            type_: Some(if warning { "Warning" } else { "Normal" }.into()),
            reason: Some(reason.into()),
            message: Some(message),
            first_timestamp: Some(time.clone()),
            last_timestamp: Some(time),
            count: Some(1),
            source: Some(EventSource {
                component: Some("zookeeper-operator".into()),
                host: None,
            }),
            ..Default::default()
        };
        if let Err(error) = self
            .kube
            .namespaced::<Event>(ns)
            .create(&PostParams::default(), &event)
            .await
        {
            tracing::warn!(%error, %reason, "recording Kubernetes Event failed");
        }
    }
}

fn now() -> Time {
    Time(Timestamp::now())
}
