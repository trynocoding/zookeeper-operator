use std::{error::Error, time::Duration};

use k8s_openapi::api::{
    apps::v1::StatefulSet,
    coordination::v1::Lease,
    core::v1::{ConfigMap, Pod, Secret, Service},
    policy::v1::PodDisruptionBudget,
};
use kube::{
    Config,
    api::{DeleteParams, Patch, PatchParams, PostParams},
};
use serde_json::json;
use zk_api::ZookeeperCluster;
use zk_build::{
    BuildInput, JAAS_CONFIG_KEY, JAAS_USERS_SECRET_TYPE, Resources, build_resources,
    selector_labels,
};
use zk_kubernetes::{
    EvictionOutcome, FIELD_MANAGER, Kubernetes, LEADER_ELECTION_ID, LeaseCandidate, LeaseOutcome,
};

const NS: &str = "default";
const NAME: &str = "rust-kubernetes";
const OTHER_MANAGER: &str = "adapter-apiserver-test";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let kube = Kubernetes::from_config(Config::infer().await?)?;
    let api = kube.namespaced::<ZookeeperCluster>(NS);
    let cluster: ZookeeperCluster = serde_json::from_value(json!({
        "apiVersion":"zookeeper.operator.io/v1alpha1",
        "kind":"ZookeeperCluster",
        "metadata":{"name":NAME,"namespace":NS},
        "spec":{"storage":{"data":{"size":"1Gi","ephemeral":true}},"config":{"maxClientCnxns":0}}
    }))?;
    let cluster = api.create(&PostParams::default(), &cluster).await?;
    assert!(kube.ensure_finalizer(&cluster).await?);
    let cluster = api.get(NAME).await?;
    assert_eq!(cluster.spec.config.max_client_cnxns, Some(0));
    assert!(!kube.ensure_finalizer(&cluster).await?);
    apply_bundle(&kube, &cluster).await?;
    status_conflict(&kube, &cluster).await?;
    eviction(&kube, &cluster).await?;
    leader_election(&kube).await?;
    credentials(&kube).await?;
    Ok(())
}

async fn credentials(kube: &Kubernetes) -> Result<(), Box<dyn Error>> {
    let api = kube.namespaced::<ZookeeperCluster>(NS);
    let secrets = kube.namespaced::<Secret>(NS);
    let cluster: ZookeeperCluster = serde_json::from_value(json!({
        "apiVersion":"zookeeper.operator.io/v1alpha1",
        "kind":"ZookeeperCluster",
        "metadata":{"name":"credentials-probe","namespace":NS},
        "spec":{"storage":{"data":{"size":"1Gi","ephemeral":true}},
        "clientAuth":{"usersSecretName":"credential-accounts"}}
    }))?;
    let cluster = api.create(&PostParams::default(), &cluster).await?;
    let admin = kube.ensure_credential(&cluster).await?;
    assert!(admin.username == b"super" && admin.password.len() == 32);
    let reused = kube.ensure_credential(&cluster).await?;
    assert_eq!(admin.hash(), reused.hash());
    assert_eq!(
        secrets.get("credentials-probe-superuser").await?.immutable,
        Some(true)
    );
    assert!(
        kube.ensure_server_jaas(&cluster, &admin)
            .await
            .unwrap_err()
            .to_string()
            .contains("reading SASL accounts Secret")
    );

    let users = |value| {
        serde_json::from_value::<Secret>(json!({
            "metadata":{"name":"credential-accounts","namespace":NS},
            "type":JAAS_USERS_SECRET_TYPE, "immutable":true, "stringData":{"client":value}
        }))
    };
    secrets
        .create(&PostParams::default(), &users("first-fixture")?)
        .await?;
    let first = kube.ensure_server_jaas(&cluster, &admin).await?.unwrap();
    assert_eq!(
        kube.ensure_server_jaas(&cluster, &admin).await?.as_deref(),
        Some(first.as_str())
    );
    let first_data = secrets.get(&first).await?.data.unwrap();
    let first_contents = std::str::from_utf8(&first_data[JAAS_CONFIG_KEY].0)?;
    assert!(first_contents.contains("user_client=\"first-fixture\""));
    secrets
        .delete("credential-accounts", &DeleteParams::default())
        .await?;
    secrets
        .create(&PostParams::default(), &users("second-fixture")?)
        .await?;
    let second = kube.ensure_server_jaas(&cluster, &admin).await?.unwrap();
    assert_ne!(first, second);
    assert_eq!(secrets.get(&first).await?.data.unwrap(), first_data);

    let hash = admin.hash();
    let resources = build_resources(&BuildInput {
        cluster: &cluster,
        seed: &zk_build::seed_members(&cluster, "cluster.local"),
        cluster_domain: "cluster.local",
        super_user_digest: "",
        jaas_secret_name: &second,
        jaas_admin_hash: &hash,
        client_tls_ca_hash: "",
        external_client: "",
        replicas: 3,
        disruption_floor: 2,
    })?;
    kube.publish(&cluster, &resources, true).await?;
    assert_eq!(kube.ensure_credential(&cluster).await?.hash(), hash);
    secrets
        .delete("credentials-probe-superuser", &DeleteParams::default())
        .await?;
    let missing = kube
        .ensure_credential(&cluster)
        .await
        .err()
        .expect("a running workload requires its original credential");
    assert!(
        missing
            .to_string()
            .contains("restore the original credential")
    );
    assert!(
        secrets
            .get_opt("credentials-probe-superuser")
            .await?
            .is_none()
    );
    println!(
        "managed SASL credential, accounts Secret rotation, and missing-credential recovery checks passed"
    );
    Ok(())
}

async fn leader_election(kube: &Kubernetes) -> Result<(), Box<dyn Error>> {
    let api = kube.namespaced::<Lease>(NS);
    let mut first = LeaseCandidate::new(kube, NS.into(), "first".into());
    let mut second = LeaseCandidate::new(kube, NS.into(), "second".into());
    assert_eq!(first.try_acquire_or_renew().await?, LeaseOutcome::Acquired);
    let created = api.get(LEADER_ELECTION_ID).await?;
    assert_eq!(
        second.try_acquire_or_renew().await?,
        LeaseOutcome::HeldByOther
    );
    assert_eq!(first.try_acquire_or_renew().await?, LeaseOutcome::Renewed);
    let renewed = api.get(LEADER_ELECTION_ID).await?.spec.unwrap();
    assert_eq!(renewed.lease_duration_seconds, Some(15));
    assert_eq!(renewed.lease_transitions, Some(0));
    assert_eq!(renewed.acquire_time, created.spec.unwrap().acquire_time);
    assert!(first.renew_remaining().unwrap() > Duration::from_secs(9));
    // Shorten the holder's recorded duration so envtest can exercise
    // takeover without waiting out the production default.
    api.patch(
        LEADER_ELECTION_ID,
        &PatchParams::default(),
        &Patch::Merge(json!({
            "spec":{"leaseDurationSeconds":1}
        })),
    )
    .await?;
    assert_eq!(
        second.try_acquire_or_renew().await?,
        LeaseOutcome::HeldByOther
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(second.try_acquire_or_renew().await?, LeaseOutcome::Acquired);
    // first still has a successful cached write. Its old resourceVersion
    // must lose to second on the optimistic path.
    assert_eq!(
        first.try_acquire_or_renew().await?,
        LeaseOutcome::HeldByOther
    );
    let current = api.get(LEADER_ELECTION_ID).await?.spec.unwrap();
    assert_eq!(current.holder_identity.as_deref(), Some("second"));
    assert_eq!(current.lease_transitions, Some(1));
    println!(
        "two Lease candidates verified acquire, renew, expiry, takeover, and stale-holder rejection"
    );
    Ok(())
}

fn bundle(cluster: &ZookeeperCluster, replicas: i32) -> Result<Resources, zk_build::BuildError> {
    let seeds = zk_build::seed_members(cluster, "cluster.local");
    build_resources(&BuildInput {
        cluster,
        seed: &seeds,
        cluster_domain: "cluster.local",
        super_user_digest: "",
        jaas_secret_name: "",
        jaas_admin_hash: "",
        client_tls_ca_hash: "",
        external_client: "",
        replicas,
        disruption_floor: 2,
    })
}

async fn apply_bundle(kube: &Kubernetes, cluster: &ZookeeperCluster) -> Result<(), Box<dyn Error>> {
    let config_api = kube.namespaced::<ConfigMap>(NS);
    let set_api = kube.namespaced::<StatefulSet>(NS);
    let service_api = kube.namespaced::<Service>(NS);
    let first = bundle(cluster, 3)?;
    let static_name = first.static_config.metadata.name.as_deref().unwrap();
    let dynamic_name = first.dynamic.metadata.name.as_deref().unwrap();
    let foreign = config_api
        .create(
            &PostParams::default(),
            &ConfigMap {
                metadata: first.static_config.metadata.clone(),
                ..Default::default()
            },
        )
        .await?;
    let error = kube.publish(cluster, &first, true).await.unwrap_err();
    assert!(error.to_string().contains("is not controlled by"));
    assert!(config_api.get_opt(dynamic_name).await?.is_none());
    assert!(set_api.get_opt(NAME).await?.is_none());
    let removed = config_api
        .delete(static_name, &DeleteParams::default())
        .await?;
    drop(removed);
    assert!(
        config_api
            .get_opt(foreign.metadata.name.as_deref().unwrap())
            .await?
            .is_none()
    );

    kube.publish(cluster, &first, true).await?;
    let created = config_api.get(static_name).await?;
    assert!(
        created
            .metadata
            .managed_fields
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|entry| entry.manager.as_deref() == Some(FIELD_MANAGER)
                && entry.operation.as_deref() == Some("Update"))
    );
    let annotate = |value| {
        json!({
            "apiVersion":"v1", "kind":"ConfigMap",
            "metadata":{"name":static_name, "annotations":{"parity.example/writer":value}}
        })
    };
    config_api
        .patch(
            static_name,
            &PatchParams::apply(OTHER_MANAGER),
            &Patch::Apply(annotate("keep")),
        )
        .await?;

    let mut changed = cluster.clone();
    changed.spec.config.tick_time = 3000;
    let running = set_api.get(NAME).await?;
    let mut resize = bundle(&changed, 4)?;
    assert_ne!(first.config_hash, resize.config_hash);
    assert!(
        kube.keep_running_revision(&changed, &running, &mut resize, false)
            .await?
    );
    assert_eq!(first.config_hash, resize.config_hash);
    kube.publish(&changed, &resize, true).await?;
    let resized = kube.read_workload(cluster).await?;
    assert_eq!(resized.stateful_replicas(), 4);
    let kept = config_api.get(static_name).await?;
    assert_eq!(kept.metadata.uid, created.metadata.uid);
    assert_eq!(
        kept.metadata.annotations.as_ref().unwrap()["parity.example/writer"],
        "keep"
    );
    assert!(
        kept.metadata
            .managed_fields
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|entry| entry.manager.as_deref() == Some(FIELD_MANAGER)
                && entry.operation.as_deref() == Some("Apply"))
    );
    config_api
        .patch(
            static_name,
            &PatchParams::apply(OTHER_MANAGER),
            &Patch::Apply(annotate("updated")),
        )
        .await?;

    changed.spec.config.admin_server.enabled = Some(false);
    changed.spec.config.metrics.enabled = Some(false);
    changed.spec.config.admin_server.port = 2181;
    changed.spec.config.metrics.port = 2181;
    let desired = bundle(&changed, 4)?;
    kube.publish(&changed, &desired, true).await?;
    let live_service = service_api
        .get(desired.headless_service.metadata.name.as_deref().unwrap())
        .await?;
    let ports = live_service.spec.unwrap().ports.unwrap();
    assert_eq!(
        ports.iter().map(|port| port.port).collect::<Vec<_>>(),
        [2181, 2888, 3888]
    );
    let set = set_api.get(NAME).await?;
    let container = &set.spec.unwrap().template.spec.unwrap().containers[0];
    assert_eq!(container.ports.as_deref().unwrap_or_default().len(), 3);
    println!(
        "create, whole-bundle ownership check, create-to-SSA, pinned revision and port pruning passed"
    );
    Ok(())
}

async fn status_conflict(
    kube: &Kubernetes,
    cluster: &ZookeeperCluster,
) -> Result<(), Box<dyn Error>> {
    let api = kube.namespaced::<ZookeeperCluster>(NS);
    let latest = api
        .patch(
            NAME,
            &PatchParams::default(),
            &Patch::Merge(json!({
                "metadata":{"annotations":{"parity.example/writer":"concurrent"}}
            })),
        )
        .await?;
    let mut desired = cluster.status.clone();
    desired.pending_join = 4;
    let stale = kube
        .persist_status(cluster, &desired, true)
        .await
        .unwrap_err();
    assert!(
        matches!(stale, zk_kubernetes::Error::Api(kube::Error::Api(status)) if status.code == 409 && status.reason == "Conflict")
    );
    assert_eq!(
        api.get(NAME).await?.metadata.resource_version,
        latest.metadata.resource_version
    );
    let updated = kube.persist_status(&latest, &desired, true).await?;
    assert_eq!(updated.status.pending_join, 4);
    assert_eq!(
        updated.metadata.annotations.as_ref().unwrap()["parity.example/writer"],
        "concurrent"
    );
    println!("actual adapter status patch returned HTTP 409, new resourceVersion succeeded");
    Ok(())
}

async fn eviction(kube: &Kubernetes, cluster: &ZookeeperCluster) -> Result<(), Box<dyn Error>> {
    let pods = kube.namespaced::<Pod>(NS);
    let budgets = kube.namespaced::<PodDisruptionBudget>(NS);
    let pod_name = format!("{NAME}-0");
    pods.create(
        &PostParams::default(),
        &serde_json::from_value(json!({
            "metadata":{"name":pod_name,"namespace":NS,"labels":selector_labels(cluster)},
            "spec":{"containers":[{"name":"zk","image":"zookeeper:3.9.7"}]}
        }))?,
    )
    .await?;
    let pod = pods
        .patch_status(
            &pod_name,
            &PatchParams::default(),
            &Patch::Merge(json!({
                "status":{"phase":"Running","conditions":[{"type":"Ready","status":"False"}]}
            })),
        )
        .await?;
    let budget = budgets.get(NAME).await?;
    let generation = budget.metadata.generation.unwrap();
    budgets
        .patch_status(
            NAME,
            &PatchParams::default(),
            &Patch::Merge(json!({
                "status":{"observedGeneration":generation,"expectedPods":3,
                "currentHealthy":1,"desiredHealthy":2,"disruptionsAllowed":0}
            })),
        )
        .await?;
    assert!(kube.disruptions_blocked(cluster, &budget).await?);
    assert_eq!(
        kube.restart_pod(&pod, false).await?,
        EvictionOutcome::BudgetBlocked
    );

    let mut stale = pod.clone();
    stale.metadata.uid = Some("old-pod-uid".into());
    let conflict = kube.restart_pod(&stale, true).await.unwrap_err();
    assert!(
        matches!(conflict, zk_kubernetes::Error::Api(kube::Error::Api(status)) if status.code == 409)
    );
    assert_eq!(pods.get(&pod_name).await?.metadata.uid, pod.metadata.uid);
    assert_eq!(
        kube.restart_pod(&pod, true).await?,
        EvictionOutcome::Evicted
    );
    assert_eq!(
        kube.restart_pod(&pod, true).await?,
        EvictionOutcome::PodMissing
    );
    println!("real PDB eviction rejection, UID-protected restart, and PodMissing passed");
    Ok(())
}
