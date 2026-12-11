use std::{
    error::Error,
    io::{self, BufRead, Write},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use ensemble_config::parse_config;
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, PersistentVolumeClaim, Pod},
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::apis::meta::v1::Time,
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use zk_api::{OperationStatus, ZookeeperCluster};
use zk_build::{REVISION_ANNOTATION, pod_disruption_budget, render_dynamic_seed, selector_labels};
use zk_controller::*;

#[derive(Deserialize)]
struct Request {
    id: String,
    input: Box<RawValue>,
}

#[derive(Deserialize)]
struct OperationKind {
    op: String,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Snapshot {
    cluster: ZookeeperCluster,
    domain: String,
    now: Option<Time>,
    stateful_set: Option<StatefulSet>,
    pods: Vec<Pod>,
    config: Option<String>,
    members: Vec<Runtime>,
    unowned_pods: i32,
    external: String,
    resources: Option<Desired>,
    operation: OperationStatus,
    pdb: Option<PodDisruptionBudget>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Runtime {
    #[serde(rename = "ID")]
    id: i32,
    pod_name: String,
    #[serde(rename = "PodIP", default)]
    pod_ip: String,
    role: String,
    reachable: bool,
    synced: bool,
    voting: Option<bool>,
    #[serde(rename = "LeaderID")]
    leader_id: i32,
    epoch: i64,
}

impl From<Runtime> for RuntimeMember {
    fn from(value: Runtime) -> Self {
        Self {
            id: value.id,
            pod_name: value.pod_name,
            pod_ip: value.pod_ip,
            role: value.role,
            reachable: value.reachable,
            synced: value.synced,
            voting: value.voting,
            leader_id: value.leader_id,
            epoch: value.epoch,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Desired {
    stateful_set: Option<StatefulSet>,
    config_hash: String,
    discovery: Option<ConfigMap>,
}

#[derive(Deserialize)]
struct OperationInput {
    now: Time,
    transition: String,
    #[serde(default)]
    operation: OperationStatus,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    phase: String,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct Entry {
    cluster: ZookeeperCluster,
    now: Time,
    stateful_set: Option<StatefulSet>,
    #[serde(default)]
    claims: Vec<PersistentVolumeClaim>,
    discovery: Option<ConfigMap>,
    #[serde(default)]
    domain: String,
    config: Option<String>,
    #[serde(default)]
    pods: Vec<Pod>,
    #[serde(default)]
    members: Vec<Runtime>,
}

#[derive(Deserialize)]
struct StorageInput {
    cluster: ZookeeperCluster,
    transition: String,
    stateful_set: Option<StatefulSet>,
    #[serde(default)]
    claims: Vec<PersistentVolumeClaim>,
    #[serde(default)]
    from: i32,
    #[serde(default)]
    to: i32,
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        let request: Request = serde_json::from_str(&line?)?;
        let input = request.input.get();
        let result = match serde_json::from_str::<OperationKind>(input)?.op.as_str() {
            "controller_snapshot" => snapshot(serde_json::from_str(input)?)?,
            "controller_operation" => operation(serde_json::from_str(input)?)?,
            "controller_entry" => entry(serde_json::from_str(input)?)?,
            "controller_storage" => storage(serde_json::from_str(input)?)?,
            kind => return Err(format!("unknown controller oracle operation {kind}").into()),
        };
        serde_json::to_writer(&mut stdout, &json!({"id": request.id, "result": result}))?;
        stdout.write_all(b"\n")?;
    }
    stdout.flush()?;
    Ok(())
}

fn storage(input: StorageInput) -> Result<Value, Box<dyn Error>> {
    let cluster = &input.cluster;
    let namespace = cluster.metadata.namespace.as_deref();
    let find_claim = |name: &str| {
        input.claims.iter().find(|claim| {
            claim.metadata.namespace.as_deref() == namespace
                && claim.metadata.name.as_deref() == Some(name)
        })
    };
    let result = match input.transition.as_str() {
        "bootstrap" => BootstrapClaims::new(cluster).and_then(|guard| {
            let selector = selector_labels(cluster);
            let listed = input.claims.iter().filter(|claim| {
                claim.metadata.namespace.as_deref() == namespace
                    && claim.metadata.labels.as_ref().is_some_and(|labels| {
                        selector
                            .iter()
                            .all(|(key, value)| labels.get(key) == Some(value))
                    })
            });
            for claim in listed {
                guard.check_listed(claim)?;
            }
            for lookup in guard.lookups() {
                guard.check_one(&lookup, find_claim(&lookup.name))?;
            }
            Ok(())
        }),
        "scale_up" => input.stateful_set.as_ref().map_or(Ok(()), |set| {
            scale_up_claim_names(cluster, set, input.from, input.to)
                .filter_map(|name| find_claim(&name).map(|claim| (name, claim)))
                .try_for_each(|(name, claim)| check_scale_up_claim(cluster, &name, claim))
        }),
        kind => return Err(format!("unknown storage operation {kind}").into()),
    };
    Ok(json!({"error": result.err().unwrap_or_default()}))
}

fn snapshot(input: Snapshot) -> Result<Value, Box<dyn Error>> {
    let mut obs = Observation {
        stateful_set: input.stateful_set,
        pods: input.pods,
        config: input
            .config
            .map(|data| parse_config(data.as_bytes()))
            .transpose()?,
        members: input.members.into_iter().map(Into::into).collect(),
        unowned_pods: input.unowned_pods,
        external_client: input.external,
        ..Default::default()
    };
    obs.pods
        .sort_unstable_by_key(|pod| pod_ordinal(pod_name(pod)));
    let cluster = &input.cluster;
    let domain = &input.domain;
    let now = input.now.ok_or("snapshot requires a clock value")?;
    let raw_plan = plan_membership(cluster, &obs, domain);
    let mut effective_plan = raw_plan.clone();
    let deferred = defer_membership(cluster, &obs, &mut effective_plan);
    let floor = disruption_floor(
        cluster,
        &obs,
        if deferred {
            obs.stateful_replicas()
        } else {
            cluster.spec.replicas
        },
    );
    let status_resources = input.resources.as_ref().map(|res| StatusResources {
        stateful_set: res.stateful_set.as_ref(),
        config_hash: &res.config_hash,
        discovery: res.discovery.as_ref(),
    });
    let status = compute_status(
        cluster,
        &obs,
        status_resources,
        input.operation,
        domain,
        &now,
    );
    let join = join_seed(cluster, &obs, domain).map(|seed| {
        json!({
            "data_b64": STANDARD.encode(seed.data), "id": seed.id, "version": seed.version,
        })
    });
    let rollout = status_resources.and_then(|res| {
        let desired = res.stateful_set?;
        let revision = template_annotation(desired, REVISION_ANNOTATION);
        let (victim, bypass, error) = match choose_rollout_victim(cluster, &obs, Some(desired)) {
            Ok(Some(choice)) => (pod_name(choice.pod), choice.bypass_pdb, String::new()),
            Ok(None) => ("", false, String::new()),
            Err(error) => ("", false, error),
        };
        let (total, updated) = rollout_progress(&obs, desired);
        Some(json!({
            "force": can_force_rollout(cluster, &obs, &effective_plan, domain, revision),
            "needed": needs_rollout(&obs, desired), "proved_revision": revision_has_serving_voter(&obs, revision),
            "total": total, "updated": updated, "hash": plan_hash(cluster, Some(desired), res.config_hash),
            "approval": approval_required(cluster, &obs, desired, res.config_hash).unwrap_or_default(),
            "victim": victim, "bypass_pdb": bypass, "error": error,
        }))
    });
    let mut result = json!({
        "raw_plan": plan(&raw_plan), "effective_plan": plan(&effective_plan), "membership_deferred": deferred,
        "prioritize_membership": should_prioritize_membership(cluster, &obs, &raw_plan),
        "seed_b64": STANDARD.encode(render_dynamic_seed(&seed(cluster, &obs, domain))),
        "floor": floor, "available": obs.available(), "ready_voting": obs.ready_voting(),
        "leader": obs.leader_pod(), "recovery_satisfied": recovery_satisfied(cluster, &obs),
        "join_seed": join, "status": status, "rollout": rollout,
    });
    if let Some(pdb) = &input.pdb {
        let protected =
            membership_disruptions_blocked(cluster, pdb, &pod_disruption_budget(cluster, floor));
        result["disruptions_blocked"] = json!(protected);
        let mut gated = effective_plan;
        gated.defer_until_disruptions_blocked(cluster, &obs, protected);
        result["plan_after_gate"] = plan(&gated);
    }
    Ok(result)
}

fn plan(plan: &Plan) -> Value {
    let kind = match &plan.action {
        Action::None => "None",
        Action::Bootstrap => "Bootstrap",
        Action::Wait(_) => "Wait",
        Action::Resize => "Resize",
        Action::Shrink => "Shrink",
        Action::SaveJoin => "SaveJoin",
        Action::ClearJoin => "ClearJoin",
        Action::SaveRecovery => "SaveRecovery",
        Action::ClearRecovery => "ClearRecovery",
        Action::AddMember(_) => "AddMember",
        Action::RemoveMember(_) => "RemoveMember",
        Action::Rollout => "Rollout",
    };
    let mut result = json!({"kind": kind, "replicas": plan.replicas});
    match &plan.action {
        Action::Wait(message) => result["message"] = json!(message),
        Action::AddMember(member) => {
            result["member_b64"] = json!(STANDARD.encode(member.server_line()))
        }
        Action::RemoveMember(id) => result["remove_id"] = json!(id),
        _ => {}
    }
    result
}

fn operation(input: OperationInput) -> Result<Value, Box<dyn Error>> {
    let OperationInput {
        now,
        transition,
        operation,
        kind,
        phase,
        message,
    } = input;
    let result = match transition.as_str() {
        "start" => start_operation(operation, &kind, &phase, message, &now),
        "wait" => wait_operation(operation, message, &now),
        "complete" => completed_operation(operation, message, &now),
        "fail" => failed_operation(operation, message, &now),
        "settle" => settle_operation(operation, &now),
        "normalize" => normalize_operation(operation),
        _ => return Err(format!("unknown operation transition {transition}").into()),
    };
    Ok(json!({"operation": result}))
}

fn entry(input: Entry) -> Result<Value, Box<dyn Error>> {
    let cluster = &input.cluster;
    let mut writes = Vec::<Value>::new();
    let mut events = Vec::<String>::new();
    let mut requeue = false;
    let mut seconds = 0;
    match reconcile_entry(cluster) {
        ReconcileEntry::EnsureFinalizer => {
            let mut finalizers = cluster.metadata.finalizers.clone().unwrap_or_default();
            finalizers.push(FINALIZER.into());
            writes.push(json!({"action":"patch", "patch":{"metadata":{"finalizers":finalizers}}}));
            requeue = true;
        }
        ReconcileEntry::Pause => {
            let status = paused_status(cluster, &input.now);
            writes.push(json!({"action":"status", "patch":status_patch(cluster, &status, false)?}));
        }
        ReconcileEntry::Finalize => {
            let delete = |object,
                          metadata: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
                          propagation: Option<&str>| {
                json!({"action":"delete","object":object,"name":metadata.name.as_deref().unwrap_or_default(),
                    "preconditions":{"uid":metadata.uid.as_deref().unwrap_or_default()},"propagation":propagation})
            };
            match plan_finalization(cluster, input.stateful_set.as_ref(), &input.claims) {
                FinalizationStep::Done => {}
                FinalizationStep::DeleteStatefulSet(set) => {
                    writes.push(delete("*v1.StatefulSet", &set.metadata, Some("Foreground")));
                    seconds = 2;
                }
                FinalizationStep::DeleteClaim(claim) => {
                    writes.push(delete("*v1.PersistentVolumeClaim", &claim.metadata, None));
                    seconds = 2;
                }
                FinalizationStep::AwaitStatefulSet | FinalizationStep::AwaitClaim => seconds = 2,
                FinalizationStep::CleanupDiscovery {
                    retained,
                    unverified,
                } => {
                    if unverified > 0 {
                        events.push(format!("Warning UnverifiedPVCsRetained retained {unverified} PVCs without a verified cluster UID"));
                    }
                    if retained > 0 {
                        events.push(format!("Normal PVCsRetained retained {retained} PVCs according to storage reclaimPolicy"));
                    }
                    if let Some(cm) = &input.discovery
                        && controlled_by(
                            &cm.metadata,
                            cluster.metadata.uid.as_deref().unwrap_or_default(),
                        )
                    {
                        writes.push(delete("*v1.ConfigMap", &cm.metadata, None));
                    }
                    let finalizers: Vec<_> = cluster
                        .metadata
                        .finalizers
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter(|value| value.as_str() != FINALIZER)
                        .collect();
                    let finalizers = if finalizers.is_empty() {
                        Value::Null
                    } else {
                        json!(finalizers)
                    };
                    writes.push(
                        json!({"action":"patch","patch":{"metadata":{"finalizers":finalizers}}}),
                    );
                }
            }
        }
        ReconcileEntry::Reconcile => {
            let obs = Observation {
                stateful_set: input.stateful_set,
                pods: input.pods,
                members: input.members.into_iter().map(Into::into).collect(),
                config: input
                    .config
                    .map(|data| parse_config(data.as_bytes()))
                    .transpose()?,
                ..Default::default()
            };
            let mut plan = plan_membership(cluster, &obs, &input.domain);
            defer_membership(cluster, &obs, &mut plan);
            let checkpoint = plan
                .checkpoint(cluster, &obs)
                .ok_or("entry fixture must terminate at a checkpoint")?;
            writes.push(
                json!({"action":"status", "patch":status_patch(cluster, &checkpoint, true)?}),
            );
            seconds = 2;
        }
    }
    Ok(json!({"writes":writes,"events":events,"requeue":requeue,"requeue_seconds":seconds}))
}
