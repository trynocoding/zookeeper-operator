use std::{
    collections::HashMap,
    future, io,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::{FutureExt, StreamExt, stream};
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Pod, Secret, Service},
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};
use kube::{
    Api, Resource, ResourceExt,
    core::NamespaceResourceScope,
    runtime::{
        Controller,
        controller::{Action, Config},
        reflector::ObjectRef,
        watcher,
    },
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use zk_api::ZookeeperCluster;
use zk_build::{JAAS_USERS_SECRET_TYPE, REVISION_ANNOTATION};
use zk_controller::{annotation, is_pod_ready};
use zk_kubernetes::{
    Kubernetes, LEADER_ELECTION_ID, LeaseCandidate, LeaseOutcome, RENEW_DEADLINE, RETRY_PERIOD,
};

use crate::{
    metrics::{Active, CONTROLLER, Metrics},
    reconcile::{Error, Reconciler},
};

pub const LEADER_NAMESPACE_FILE: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
const WATCH_RESYNC: Duration = Duration::from_secs(10 * 60 * 60);

pub async fn run(
    kube: Kubernetes,
    namespace: String,
    domain: String,
    leader_namespace: Option<String>,
    stop: CancellationToken,
    metrics: Arc<Metrics>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let reconciler = Reconciler { kube, domain };
    let Some(leader_namespace) = leader_namespace else {
        return queue(reconciler, &namespace, stop, metrics).await;
    };
    let leader = metrics.leader.with_label_values(&[LEADER_ELECTION_ID]);
    leader.set(0);
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    random[6] = (random[6] & 0x0f) | 0x40;
    random[8] = (random[8] & 0x3f) | 0x80;
    let uuid = hex::encode(random);
    let hostname = hostname::get()?.to_string_lossy().into_owned();
    let identity = format!(
        "{hostname}_{}-{}-{}-{}-{}",
        &uuid[..8],
        &uuid[8..12],
        &uuid[12..16],
        &uuid[16..20],
        &uuid[20..]
    );
    let mut candidate = LeaseCandidate::new(&reconciler.kube, leader_namespace, identity);
    loop {
        let acquired = tokio::select! {
            biased;
            () = stop.cancelled() => return Ok(()),
            acquired = attempt(&mut candidate) => acquired,
        };
        if acquired {
            break;
        }
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            () = sleep(RETRY_PERIOD) => {}
        }
    }
    tracing::info!("successfully acquired lease");
    let _leader = Active::new(leader);
    tokio::select! {
        biased;
        () = maintain_lease(&mut candidate) => Err(io::Error::other("leader election lost").into()),
        result = queue(reconciler, &namespace, stop, metrics) => result,
    }
}

async fn attempt(candidate: &mut LeaseCandidate) -> bool {
    // Allow additional attempts within the 10 second renewal deadline.
    let deadline = candidate
        .renew_remaining()
        .unwrap_or(RENEW_DEADLINE)
        .min(RENEW_DEADLINE / 2);
    match timeout(deadline, candidate.try_acquire_or_renew()).await {
        Ok(Ok(LeaseOutcome::Acquired | LeaseOutcome::Renewed)) => true,
        Ok(Ok(LeaseOutcome::HeldByOther)) | Err(_) => false,
        Ok(Err(error)) => {
            tracing::warn!(%error, "updating leader election Lease failed");
            false
        }
    }
}

async fn maintain_lease(candidate: &mut LeaseCandidate) {
    loop {
        let remaining = candidate.renew_remaining().unwrap_or_default();
        if remaining.is_zero() {
            return;
        }
        sleep(RETRY_PERIOD.min(remaining)).await;
        if candidate
            .renew_remaining()
            .is_none_or(|remaining| remaining.is_zero())
        {
            return;
        }
        attempt(candidate).await;
    }
}

#[derive(Clone)]
struct Queue {
    reconciler: Reconciler,
    stop: CancellationToken,
    errors: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
    metrics: Arc<Metrics>,
}

fn api<K>(kube: &Kubernetes, namespace: &str) -> Api<K>
where
    K: Resource<DynamicType = (), Scope = NamespaceResourceScope>,
{
    if namespace.is_empty() {
        Api::all(kube.client().clone())
    } else {
        kube.namespaced(namespace)
    }
}

async fn queue(
    reconciler: Reconciler,
    namespace: &str,
    stop: CancellationToken,
    metrics: Arc<Metrics>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let watched = watcher::Config::default();
    let kube = &reconciler.kube;
    let clusters = api::<ZookeeperCluster>(kube, namespace);
    let controller = Controller::new(clusters, watched.clone());
    let store = controller.store();
    let accounts_store = store.clone();
    let pods = pod_events(api(kube, namespace), watched.clone());
    let resync = stream::unfold((), |()| async {
        sleep(WATCH_RESYNC).await;
        Some(((), ()))
    });
    metrics.start_controller();
    let context = Queue {
        reconciler: reconciler.clone(),
        stop: stop.clone(),
        errors: Arc::default(),
        metrics,
    };
    let responses = controller
        .owns(api::<StatefulSet>(kube, namespace), watched.clone())
        .owns(api::<ConfigMap>(kube, namespace), watched.clone())
        .owns(api::<Service>(kube, namespace), watched.clone())
        .owns(api::<Secret>(kube, namespace), watched.clone())
        .owns(api::<PodDisruptionBudget>(kube, namespace), watched.clone())
        .watches_stream(pods, |pod: Pod| {
            let name = pod
                .labels()
                .get("app.kubernetes.io/instance")
                .filter(|name| !name.is_empty());
            pod.namespace()
                .zip(name)
                .map(|(namespace, name)| ObjectRef::new(name).within(&namespace))
        })
        .watches(api::<Secret>(kube, namespace), watched, move |secret| {
            if secret.type_.as_deref() != Some(JAAS_USERS_SECRET_TYPE) {
                return Vec::new();
            }
            let name = secret.name_any();
            accounts_store
                .state_filter(|cluster| {
                    cluster.metadata.namespace == secret.metadata.namespace
                        && cluster
                            .spec
                            .client_auth
                            .as_ref()
                            .is_some_and(|auth| auth.users_secret_name == name)
                })
                .into_iter()
                .map(|cluster| ObjectRef::from_obj(cluster.as_ref()))
                .collect()
        })
        .reconcile_all_on(resync)
        .with_config(Config::default().concurrency(1))
        .graceful_shutdown_on(stop.cancelled_owned())
        .run(reconcile, retry, Arc::new(context));
    responses
        .for_each(|response| {
            if let Err(error) = response {
                tracing::warn!(%error, "controller reconciliation failed");
            }
            future::ready(())
        })
        .await;
    Ok(())
}

async fn reconcile(cluster: Arc<ZookeeperCluster>, ctx: Arc<Queue>) -> Result<Action, Error> {
    let metrics = &ctx.metrics;
    let _active = Active::new(metrics.workers.with_label_values(&[CONTROLLER]));
    let _timer = metrics
        .reconcile_time
        .with_label_values(&[CONTROLLER])
        .start_timer();
    let result = tokio::select! {
        biased;
        () = ctx.stop.cancelled() => return Ok(Action::await_change()),
        result = AssertUnwindSafe(ctx.reconciler.reconcile(&cluster)).catch_unwind() => result,
    };
    let result = match result {
        Ok(result) => result,
        Err(cause) => {
            metrics
                .reconcile_panics
                .with_label_values(&[CONTROLLER])
                .inc();
            let reason = cause
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| cause.downcast_ref::<&str>().copied())
                .unwrap_or("unknown panic");
            Err(Error::Policy(format!("panic: {reason} [recovered]")))
        }
    };
    let label = match &result {
        Err(_) => {
            metrics
                .reconcile_errors
                .with_label_values(&[CONTROLLER])
                .inc();
            "error"
        }
        Ok(None) => "success",
        Ok(Some(delay)) if delay.is_zero() => "requeue",
        Ok(Some(_)) => "requeue_after",
    };
    metrics
        .reconcile_total
        .with_label_values(&[CONTROLLER, label])
        .inc();
    match result {
        Ok(after) => {
            ctx.errors
                .lock()
                .expect("reconciliation retry table")
                .remove(cluster.metadata.uid.as_deref().unwrap_or_default());
            Ok(after.map_or_else(Action::await_change, Action::requeue))
        }
        Err(error) => Err(error),
    }
}

fn retry(cluster: Arc<ZookeeperCluster>, _: &Error, ctx: Arc<Queue>) -> Action {
    let mut errors = ctx.errors.lock().expect("reconciliation retry table");
    let now = Instant::now();
    errors.retain(|_, (_, last)| now.duration_since(*last) < Duration::from_secs(3600));
    let (count, last) = errors
        .entry(cluster.metadata.uid.clone().unwrap_or_default())
        .or_insert((0, now));
    let duration = Duration::from_millis((5_u64 << (*count).min(18)).min(1_000_000));
    *count += 1;
    *last = now;
    Action::requeue(duration)
}

fn pod_events(
    api: Api<Pod>,
    config: watcher::Config,
) -> impl futures::Stream<Item = Result<Pod, watcher::Error>> + Send {
    type PodState = (Option<String>, bool, String);
    watcher::watcher(api, config)
        .scan(
            HashMap::<(String, String), PodState>::new(),
            |stored, event| {
                let output = match event {
                    Ok(watcher::Event::Init) => {
                        stored.clear();
                        None
                    }
                    Ok(watcher::Event::InitDone) => None,
                    Ok(watcher::Event::Delete(pod)) => {
                        stored.remove(&pod_key(&pod.metadata));
                        Some(Ok(pod))
                    }
                    Ok(watcher::Event::Apply(pod) | watcher::Event::InitApply(pod)) => {
                        let state = (
                            pod.status.as_ref().and_then(|status| status.phase.clone()),
                            is_pod_ready(&pod),
                            annotation(&pod.metadata, REVISION_ANNOTATION).to_owned(),
                        );
                        let old = stored.insert(pod_key(&pod.metadata), state.clone());
                        (old.as_ref() != Some(&state)).then_some(Ok(pod))
                    }
                    Err(error) => Some(Err(error)),
                };
                future::ready(Some(output))
            },
        )
        .filter_map(future::ready)
}

fn pod_key(metadata: &ObjectMeta) -> (String, String) {
    (
        metadata.namespace.clone().unwrap_or_default(),
        metadata.name.clone().unwrap_or_default(),
    )
}
