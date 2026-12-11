use futures::future::join_all;
use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
};
use zk_api::ZookeeperCluster;
use zk_build::client_port;
use zk_controller::{Observation, pod_admin_port, pod_id, pod_name};
use zk_ensemble::{Auth, Client, MemberProbe, PodRef, Tls};
use zk_kubernetes::{Kubernetes, OperatorCredential};

use crate::{client_tls::client_tls, reconcile::Error};

pub(crate) async fn observe(
    kube: &Kubernetes,
    cluster: &ZookeeperCluster,
    credential: &OperatorCredential,
    domain: &str,
) -> Result<(Observation, Option<Client>), Error> {
    let stateful_set = kube.read_stateful_set(cluster).await?;
    let tls = client_tls(kube, cluster, stateful_set.as_ref(), domain).await?;
    let external_client = kube.external_client(cluster).await?;
    let (pods, unowned_pods) = if let Some(set) = &stateful_set {
        kube.read_pods(cluster, set).await?
    } else {
        (Vec::new(), 0)
    };
    let mut obs = Observation {
        stateful_set,
        pods,
        unowned_pods,
        external_client,
        client_tls_ca_hash: tls
            .as_ref()
            .map(|tls| tls.ca_hash.clone())
            .unwrap_or_default(),
        ..Default::default()
    };
    let candidates: Vec<_> = obs
        .pods
        .iter()
        .map(|pod| PodRef {
            id: pod_id(pod_name(pod)),
            name: pod_name(pod).into(),
            ip: pod
                .status
                .as_ref()
                .and_then(|status| status.pod_ip.as_deref())
                .and_then(|ip| ip.parse::<IpAddr>().ok()),
            admin_port: pod_admin_port(pod),
        })
        .collect();
    let mut seen = HashSet::new();
    let port = client_port(cluster) as u16;
    let endpoints: Vec<_> = candidates
        .iter()
        .filter_map(|pod| pod.ip)
        .filter(|ip| seen.insert(*ip))
        .map(|ip| SocketAddr::new(ip, port))
        .collect();
    if endpoints.is_empty() {
        return Ok((obs, None));
    }
    let auth = if cluster.spec.client_auth.is_some() {
        Auth::Sasl {
            username: str::from_utf8(&credential.username)
                .map_err(|_| Error::Policy("invalid ZooKeeper SASL username".into()))?,
            password: str::from_utf8(&credential.password)
                .map_err(|_| Error::Policy("invalid ZooKeeper SASL password".into()))?,
        }
    } else {
        Auth::Digest {
            username: &credential.username,
            password: &credential.password,
        }
    };
    let dial_tls = tls.as_ref().map(|tls| Tls {
        ca_pem: &tls.ca_pem,
        server_name: &tls.server_name,
    });
    let session = match Client::dial(&endpoints, auth, dial_tls).await {
        Ok(session) => session,
        Err(error) => {
            tracing::info!(%error, "ensemble dial failed");
            return Ok((obs, None));
        }
    };
    match session.config().await {
        Ok(config) => obs.config = Some(config),
        Err(error) => tracing::info!(%error, "reading /zookeeper/config failed"),
    }
    let admin = &cluster.spec.config.admin_server;
    let admin_port = if admin.enabled.unwrap_or(true) {
        admin.port
    } else {
        0
    };
    let probe = MemberProbe::new(admin_port).map_err(|error| Error::Policy(error.to_string()))?;
    obs.members = join_all(candidates.iter().map(|pod| probe.observe(pod)))
        .await
        .into_iter()
        .map(|(member, error)| {
            if let Some(error) = error {
                tracing::debug!(pod = %member.pod_name, %error, "reading member status failed");
            }
            member
        })
        .collect();
    Ok((obs, Some(session)))
}
