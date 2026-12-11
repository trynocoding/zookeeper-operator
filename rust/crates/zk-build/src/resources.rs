use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::IpAddr,
};

use ensemble_config::Member;
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{
            ConfigMap, LoadBalancerStatus, Service, ServicePort, ServiceSpec, ServiceStatus,
        },
        policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec, PodDisruptionBudgetStatus},
    },
    apimachinery::pkg::{apis::meta::v1::LabelSelector, util::intstr::IntOrString},
};
use serde::{Serialize, Serializer};
use zk_api::ZookeeperCluster;

use crate::{
    ConfigMapError,
    config::{CLIENT_PORT, ELECTION_PORT, QUORUM_PORT, SECURE_CLIENT_PORT, lower_property},
    config_maps::{cluster_name, go_json_string, resource_metadata, selector_labels},
    render_config_maps,
    revision::{omit_empty_pull_secret_names, short_hash},
    stateful_set::build_stateful_set,
};

pub struct BuildInput<'a> {
    pub cluster: &'a ZookeeperCluster,
    pub seed: &'a [Member],
    pub cluster_domain: &'a str,
    pub super_user_digest: &'a str,
    pub jaas_secret_name: &'a str,
    pub jaas_admin_hash: &'a str,
    pub client_tls_ca_hash: &'a str,
    pub external_client: &'a str,
    pub replicas: i32,
    pub disruption_floor: i32,
}

#[derive(Serialize)]
pub struct Resources {
    #[serde(serialize_with = "serialize_stateful_set")]
    pub stateful_set: StatefulSet,
    pub dynamic: ConfigMap,
    pub static_config: ConfigMap,
    pub discovery: Option<ConfigMap>,
    pub headless_service: Service,
    pub client_service: Service,
    pub admin_service: Service,
    pub metrics_service: Service,
    pub pdb: PodDisruptionBudget,
    pub config_hash: String,
}

#[derive(Debug)]
pub enum BuildError {
    Config(ConfigMapError),
    Serialization(serde_json::Error),
}

impl fmt::Display for BuildError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => error.fmt(out),
            Self::Serialization(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Config(error) => Some(error),
            Self::Serialization(error) => Some(error),
        }
    }
}

/// Renders the desired resources before the caller attaches owner references or submits them.
pub fn build_resources(input: &BuildInput<'_>) -> Result<Resources, BuildError> {
    let cluster = input.cluster;
    let config = render_config_maps(cluster, input.seed, input.jaas_secret_name)
        .map_err(BuildError::Config)?;
    let stateful_set =
        build_stateful_set(input, &config.config_hash).map_err(BuildError::Serialization)?;
    let client = &cluster.spec.services.client;
    let client_type = if client.type_.is_empty() {
        "ClusterIP"
    } else {
        &client.type_
    };
    let headless_service = service(cluster, "headless", None, &resource_ports(cluster));
    let mut client_service = service(
        cluster,
        "client",
        Some(client_type),
        &[("client", client_port(cluster))],
    );
    let mut admin_service = service(
        cluster,
        "admin",
        Some("ClusterIP"),
        &[("admin", cluster.spec.config.admin_server.port)],
    );
    let metrics_service = service(
        cluster,
        "metrics",
        Some("ClusterIP"),
        &[("metrics", cluster.spec.config.metrics.port)],
    );
    if !client.annotations.is_empty() {
        client_service.metadata.annotations = Some(client.annotations.clone());
    }
    let admin_annotations = &cluster.spec.services.admin.annotations;
    if !admin_annotations.is_empty() {
        admin_service.metadata.annotations = Some(admin_annotations.clone());
    }
    Ok(Resources {
        stateful_set,
        dynamic: config.dynamic,
        static_config: config.static_config,
        discovery: cluster
            .spec
            .discovery
            .enabled
            .unwrap_or(true)
            .then(|| discovery_config_map(input)),
        headless_service,
        client_service,
        admin_service,
        metrics_service,
        pdb: pod_disruption_budget(cluster, input.disruption_floor),
        config_hash: config.config_hash,
    })
}

fn serialize_stateful_set<S: Serializer>(
    sts: &StatefulSet,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    stateful_set_wire(sts)
        .map_err(serde::ser::Error::custom)?
        .serialize(serializer)
}

/// Encodes the StatefulSet in the form sent to the Kubernetes API by the operator.
pub fn stateful_set_wire(sts: &StatefulSet) -> Result<serde_json::Value, serde_json::Error> {
    // k8s-openapi also writes the GVK of embedded claims. Go omits it in templates.
    let mut wire = serde_json::to_value(sts)?;
    if let Some(template) = wire.pointer_mut("/spec/template") {
        omit_empty_pull_secret_names(template);
    }
    if let Some(claims) = wire
        .pointer_mut("/spec/volumeClaimTemplates")
        .and_then(serde_json::Value::as_array_mut)
    {
        for claim in claims {
            if let Some(fields) = claim.as_object_mut() {
                fields.remove("apiVersion");
                fields.remove("kind");
            }
        }
    }
    Ok(wire)
}

pub fn client_port(cluster: &ZookeeperCluster) -> i32 {
    if cluster.spec.client_tls.is_some() {
        SECURE_CLIENT_PORT
    } else {
        CLIENT_PORT
    }
}

pub(crate) fn resource_ports(cluster: &ZookeeperCluster) -> Vec<(&'static str, i32)> {
    let config = &cluster.spec.config;
    let mut ports = vec![
        ("client", client_port(cluster)),
        ("quorum", QUORUM_PORT),
        ("election", ELECTION_PORT),
    ];
    if config.admin_server.enabled.unwrap_or(true) {
        ports.push(("admin", config.admin_server.port));
    }
    if config.metrics.enabled.unwrap_or(true) {
        ports.push(("metrics", config.metrics.port));
    }
    ports
}

pub fn client_hostname(cluster: &ZookeeperCluster, domain: &str) -> String {
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or_default();
    format!("{}-client.{namespace}.svc.{domain}", cluster_name(cluster))
}

pub(crate) fn label_selector(cluster: &ZookeeperCluster) -> LabelSelector {
    LabelSelector {
        match_labels: Some(selector_labels(cluster)),
        ..LabelSelector::default()
    }
}

fn service(
    cluster: &ZookeeperCluster,
    suffix: &str,
    type_: Option<&str>,
    ports: &[(&str, i32)],
) -> Service {
    Service {
        metadata: resource_metadata(cluster, format!("{}-{suffix}", cluster_name(cluster))),
        spec: Some(ServiceSpec {
            type_: type_.map(str::to_owned),
            cluster_ip: type_.is_none().then(|| "None".into()),
            publish_not_ready_addresses: type_.is_none().then_some(true),
            selector: Some(selector_labels(cluster)),
            ports: Some(
                ports
                    .iter()
                    .map(|&(name, port)| ServicePort {
                        name: Some(name.into()),
                        port,
                        target_port: Some(IntOrString::String(name.into())),
                        ..ServicePort::default()
                    })
                    .collect(),
            ),
            ..ServiceSpec::default()
        }),
        status: Some(ServiceStatus {
            load_balancer: Some(LoadBalancerStatus::default()),
            ..ServiceStatus::default()
        }),
    }
}

/// Applies the spec minimum as an extra floor over the observed safety floor.
pub fn pod_disruption_budget(cluster: &ZookeeperCluster, floor: i32) -> PodDisruptionBudget {
    let mut minimum = floor;
    if minimum == 0 && cluster.spec.replicas > 0 {
        minimum = cluster.spec.replicas / 2 + 1;
    }
    if let Some(requested) = cluster.spec.disruption_budget.min_available {
        minimum = minimum.max(requested);
    }
    PodDisruptionBudget {
        metadata: resource_metadata(cluster, cluster_name(cluster).into()),
        spec: Some(PodDisruptionBudgetSpec {
            min_available: Some(IntOrString::Int(minimum)),
            selector: Some(label_selector(cluster)),
            unhealthy_pod_eviction_policy: Some("IfHealthyBudget".into()),
            ..PodDisruptionBudgetSpec::default()
        }),
        status: Some(PodDisruptionBudgetStatus::default()),
    }
}

fn discovery_config_map(input: &BuildInput<'_>) -> ConfigMap {
    let cluster = input.cluster;
    let port = client_port(cluster);
    let mut members: Vec<_> = input.seed.iter().collect();
    members.sort_by_key(|member| member.id);
    let hosts = members
        .iter()
        .map(|member| host_port(&member.host, port))
        .collect::<Vec<_>>()
        .join(&b',');

    // Hash the Go string bytes before JSON replaces invalid UTF-8 in the seed.
    let mut data = BTreeMap::from([
        (
            "ZOOKEEPER",
            host_port(
                client_hostname(cluster, input.cluster_domain).as_bytes(),
                port,
            ),
        ),
        ("ZOOKEEPER_HOSTS", hosts),
        ("ZOOKEEPER_PORT", port.to_string().into_bytes()),
        (
            "ZOOKEEPER_TLS",
            cluster.spec.client_tls.is_some().to_string().into_bytes(),
        ),
        ("ZOOKEEPER_CHROOT", Vec::new()),
    ]);
    if !input.external_client.is_empty() {
        data.insert(
            "ZOOKEEPER_EXTERNAL",
            input.external_client.as_bytes().to_vec(),
        );
    }
    let hash_input = data
        .iter()
        .flat_map(|(key, value)| {
            key.bytes()
                .chain([0])
                .chain(value.iter().copied())
                .chain([0])
        })
        .collect::<Vec<_>>();
    data.insert(
        "ZOOKEEPER_DISCOVERY_HASH",
        short_hash(&hash_input).into_bytes(),
    );
    ConfigMap {
        metadata: resource_metadata(cluster, format!("{}-discovery", cluster_name(cluster))),
        data: Some(
            data.into_iter()
                .map(|(key, value)| (key.into(), go_json_string(&value)))
                .collect(),
        ),
        ..ConfigMap::default()
    }
}

fn host_port(host: &[u8], port: i32) -> Vec<u8> {
    let mut endpoint = Vec::new();
    if host.contains(&b':') {
        endpoint.push(b'[');
        endpoint.extend_from_slice(host);
        endpoint.push(b']');
    } else {
        endpoint.extend_from_slice(host);
    }
    endpoint.push(b':');
    endpoint.extend_from_slice(port.to_string().as_bytes());
    endpoint
}

/// Formats the published LoadBalancer addresses once its client port is current.
pub fn load_balancer_client_endpoints(service: &Service, client_port: i32) -> String {
    let Some(spec) = &service.spec else {
        return String::new();
    };
    if service
        .metadata
        .deletion_timestamp
        .as_ref()
        .is_some_and(|time| {
            // Go's zero time is 0001-01-01T00:00:00Z.
            time.0.as_second() != -62_135_596_800 || time.0.subsec_nanosecond() != 0
        })
        || spec.type_.as_deref() != Some("LoadBalancer")
        || !spec
            .ports
            .iter()
            .flatten()
            .any(|port| port.name.as_deref() == Some("client") && port.port == client_port)
    {
        return String::new();
    }
    let ingress = service
        .status
        .as_ref()
        .and_then(|status| status.load_balancer.as_ref())
        .and_then(|load_balancer| load_balancer.ingress.as_deref())
        .unwrap_or_default();
    let mut endpoints = BTreeSet::new();
    for address in ingress {
        if let Some(hostname) = &address.hostname {
            let host = lower_property(hostname.strip_suffix('.').unwrap_or(hostname));
            if dns_subdomain(&host) {
                endpoints.insert(format!("{host}:{client_port}"));
            }
        }
        if let Some(ip) = address
            .ip
            .as_deref()
            .and_then(|ip| ip.parse::<IpAddr>().ok())
        {
            let ip = match ip {
                IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
                _ => ip,
            };
            if !ip.is_unspecified() {
                endpoints.insert(match ip {
                    IpAddr::V4(ip) => format!("{ip}:{client_port}"),
                    IpAddr::V6(ip) => format!("[{ip}]:{client_port}"),
                });
            }
        }
    }
    endpoints.into_iter().collect::<Vec<_>>().join(",")
}

fn dns_subdomain(host: &str) -> bool {
    host.len() <= 253
        && host.split('.').all(|label| {
            label
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}
