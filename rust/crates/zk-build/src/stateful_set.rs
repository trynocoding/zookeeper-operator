use std::{collections::BTreeMap, fmt::Write};

use k8s_openapi::{
    api::{
        apps::v1::{StatefulSet, StatefulSetSpec, StatefulSetStatus, StatefulSetUpdateStrategy},
        core::v1::{
            Affinity, Capabilities, ConfigMapVolumeSource, Container, ContainerPort,
            EmptyDirVolumeSource, EnvVar, ExecAction, KeyToPath, PersistentVolumeClaim,
            PersistentVolumeClaimSpec, PersistentVolumeClaimStatus, PodAffinityTerm,
            PodAntiAffinity, PodSecurityContext, PodSpec, PodTemplateSpec, Probe, ResourceClaim,
            ResourceRequirements, SeccompProfile, SecretVolumeSource, SecurityContext, Volume,
            VolumeMount, VolumeResourceRequirements, WeightedPodAffinityTerm,
        },
    },
    apimachinery::pkg::{api::resource::Quantity, apis::meta::v1::ObjectMeta},
};
use zk_api::{SchedulingSpec, ZookeeperCluster};

use crate::{
    JAAS_ADMIN_HASH_ANNOTATION, JAAS_ADMIN_USER, JAAS_CONFIG_KEY,
    config::{CLIENT_PORT, SECURE_CLIENT_PORT},
    config_maps::{claim_labels, cluster_name, common_labels, resource_metadata},
    resources::{BuildInput, client_hostname, label_selector, resource_ports},
    revision::{REVISION_ANNOTATION, revision_input, short_hash},
};

const BOOTSTRAP: &str = include_str!("bootstrap.sh");
const CONFIG_HASH_ANNOTATION: &str = "zookeeper.operator.io/config-hash";
const TLS_CA_HASH_ANNOTATION: &str = "zookeeper.operator.io/client-tls-ca-hash";

/// Uses the observed/planned replica count, which can differ from the CR's desired count.
pub fn build_stateful_set(
    input: &BuildInput<'_>,
    config_hash: &str,
) -> Result<StatefulSet, serde_json::Error> {
    let cluster = input.cluster;
    let spec = &cluster.spec;
    let name = cluster_name(cluster);
    let image = format!("{}:{}", spec.image.repository, spec.image.tag);
    let pull_policy = (!spec.image.pull_policy.is_empty()).then(|| spec.image.pull_policy.clone());
    let mut labels = spec.pod_metadata.labels.clone();
    labels.extend(common_labels(cluster));
    let mut annotations = spec.pod_metadata.annotations.clone();
    annotations.insert(CONFIG_HASH_ANNOTATION.into(), config_hash.into());

    let (mut volumes, claims) = storage(cluster);
    volumes.extend([
        config_volume("config", format!("{name}-config")),
        config_volume("static-config", format!("{name}-config-{config_hash}")),
        empty_volume("logs", EmptyDirVolumeSource::default()),
        empty_volume("tmp", EmptyDirVolumeSource::default()),
    ]);

    let mut init = Container {
        args: Some(vec![bootstrap_script(spec.client_tls.is_some())]),
        command: Some(vec!["/bin/sh".into(), "-c".into()]),
        volume_mounts: Some(vec![
            mount("data", "/data", false),
            mount("config", "/config", true),
            mount("static-config", "/static-config", true),
        ]),
        ..container("init-config", &image, pull_policy.clone())
    };
    let (startup, liveness, readiness) = probes(input);
    let mut server = Container {
        args: Some(vec![
            "zkServer.sh".into(),
            "--config".into(),
            "/data/conf".into(),
            "start-foreground".into(),
        ]),
        ports: Some(
            resource_ports(cluster)
                .into_iter()
                .map(|(name, port)| ContainerPort {
                    name: Some(name.into()),
                    container_port: port,
                    ..ContainerPort::default()
                })
                .collect(),
        ),
        resources: Some(server_requirements(&spec.resources)),
        startup_probe: Some(startup),
        liveness_probe: Some(liveness),
        readiness_probe: Some(readiness),
        ..container("zookeeper", &image, pull_policy)
    };
    let mut server_mounts = vec![
        mount("data", "/data", false),
        mount("logs", "/logs", false),
        mount("tmp", "/tmp", false),
    ];
    let data_log_dir = if spec.storage.transaction_log.is_some() {
        server_mounts.push(mount("datalog", "/datalog", false));
        "/datalog"
    } else {
        "/data"
    };
    let mut server_env = vec![
        env("ZOO_CONF_DIR", "/data/conf"),
        env("ZOOCFGDIR", "/data/conf"),
        env("ZOO_DATA_DIR", "/data"),
        env("ZOO_DATA_LOG_DIR", data_log_dir),
        env("ZOO_LOG_DIR", "/logs"),
        env(
            "ZOO_LOG4J_PROP",
            format!("{},CONSOLE", spec.observability.logging.level),
        ),
        env("SERVER_JVMFLAGS", jvm_flags(input)),
    ];
    if spec.client_auth.is_some() {
        server_mounts.push(mount("client-auth", "/client-auth", true));
        volumes.push(secret_volume(
            "client-auth",
            input.jaas_secret_name,
            &[JAAS_CONFIG_KEY],
            Some(0o440),
        ));
        annotations.insert(
            JAAS_ADMIN_HASH_ANNOTATION.into(),
            input.jaas_admin_hash.into(),
        );
    }
    if let Some(tls) = &spec.client_tls {
        init.volume_mounts.get_or_insert_default().extend([
            mount("client-tls", "/client-tls", false),
            mount("client-tls-secret", "/client-tls-secret", true),
        ]);
        server_mounts.push(mount("client-tls", "/client-tls", true));
        server_env.push(env(
            "ZOOKEEPER_TLS_SERVER_NAME",
            client_hostname(cluster, input.cluster_domain),
        ));
        volumes.extend([
            secret_volume(
                "client-tls-secret",
                &tls.secret_name,
                &["tls.crt", "tls.key", "ca.crt"],
                None,
            ),
            empty_volume(
                "client-tls",
                EmptyDirVolumeSource {
                    medium: Some("Memory".into()),
                    size_limit: None,
                },
            ),
        ]);
        annotations.insert(
            TLS_CA_HASH_ANNOTATION.into(),
            input.client_tls_ca_hash.into(),
        );
    }
    server.volume_mounts = Some(server_mounts);
    server.env = Some(server_env);

    // The shared CRD serializer applies Go's omission rules to optional
    // Kubernetes fields in affinity, tolerations and topology spread constraints.
    let scheduling: SchedulingSpec =
        serde_json::from_value(serde_json::to_value(&spec.scheduling)?)?;
    let mut template = PodTemplateSpec {
        metadata: Some(ObjectMeta {
            labels: Some(labels),
            annotations: Some(annotations),
            ..ObjectMeta::default()
        }),
        spec: Some(PodSpec {
            containers: vec![server],
            init_containers: Some(vec![init]),
            volumes: Some(volumes),
            automount_service_account_token: Some(false),
            termination_grace_period_seconds: Some(
                scheduling.termination_grace_period_seconds.unwrap_or(60),
            ),
            security_context: Some(PodSecurityContext {
                run_as_non_root: Some(true),
                run_as_user: Some(1000),
                run_as_group: Some(1000),
                fs_group: Some(1000),
                fs_group_change_policy: Some("OnRootMismatch".into()),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".into(),
                    localhost_profile: None,
                }),
                ..PodSecurityContext::default()
            }),
            image_pull_secrets: nonempty(spec.image_pull_secrets.clone()),
            node_selector: (!scheduling.node_selector.is_empty())
                .then_some(scheduling.node_selector),
            tolerations: nonempty(scheduling.tolerations),
            affinity: Some(
                scheduling
                    .affinity
                    .unwrap_or_else(|| default_affinity(cluster)),
            ),
            topology_spread_constraints: nonempty(scheduling.topology_spread_constraints),
            priority_class_name: (!scheduling.priority_class_name.is_empty())
                .then_some(scheduling.priority_class_name),
            ..PodSpec::default()
        }),
    };
    let revision = short_hash(&revision_input(&template)?);
    template
        .metadata
        .get_or_insert_default()
        .annotations
        .get_or_insert_default()
        .insert(REVISION_ANNOTATION.into(), revision);

    Ok(StatefulSet {
        metadata: resource_metadata(cluster, name.into()),
        spec: Some(StatefulSetSpec {
            service_name: Some(format!("{name}-headless")),
            replicas: Some(input.replicas),
            pod_management_policy: Some("Parallel".into()),
            update_strategy: Some(StatefulSetUpdateStrategy {
                type_: Some("OnDelete".into()),
                rolling_update: None,
            }),
            selector: label_selector(cluster),
            template,
            volume_claim_templates: nonempty(claims),
            ..StatefulSetSpec::default()
        }),
        status: Some(StatefulSetStatus {
            available_replicas: Some(0),
            ..StatefulSetStatus::default()
        }),
    })
}

fn nonempty<T>(items: Vec<T>) -> Option<Vec<T>> {
    (!items.is_empty()).then_some(items)
}

fn container(name: &str, image: &str, image_pull_policy: Option<String>) -> Container {
    Container {
        name: name.into(),
        image: Some(image.into()),
        image_pull_policy,
        resources: Some(ResourceRequirements::default()),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            read_only_root_filesystem: Some(true),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".into()]),
                add: None,
            }),
            run_as_non_root: Some(true),
            ..SecurityContext::default()
        }),
        ..Container::default()
    }
}

fn mount(name: &str, path: &str, read_only: bool) -> VolumeMount {
    VolumeMount {
        name: name.into(),
        mount_path: path.into(),
        read_only: read_only.then_some(true),
        ..VolumeMount::default()
    }
}

fn env(name: &str, value: impl Into<String>) -> EnvVar {
    EnvVar {
        name: name.into(),
        value: Some(value.into()),
        value_from: None,
    }
}

fn config_volume(name: &str, map_name: String) -> Volume {
    Volume {
        name: name.into(),
        config_map: Some(ConfigMapVolumeSource {
            name: map_name,
            ..ConfigMapVolumeSource::default()
        }),
        ..Volume::default()
    }
}

fn empty_volume(name: &str, source: EmptyDirVolumeSource) -> Volume {
    Volume {
        name: name.into(),
        empty_dir: Some(source),
        ..Volume::default()
    }
}

fn secret_volume(name: &str, secret: &str, keys: &[&str], default_mode: Option<i32>) -> Volume {
    Volume {
        name: name.into(),
        secret: Some(SecretVolumeSource {
            secret_name: (!secret.is_empty()).then(|| secret.to_owned()),
            items: Some(
                keys.iter()
                    .map(|&key| KeyToPath {
                        key: key.into(),
                        path: key.into(),
                        mode: None,
                    })
                    .collect(),
            ),
            default_mode,
            optional: None,
        }),
        ..Volume::default()
    }
}

fn storage(cluster: &ZookeeperCluster) -> (Vec<Volume>, Vec<PersistentVolumeClaim>) {
    let mut volumes = Vec::new();
    let mut claims = Vec::new();
    let spec = &cluster.spec.storage;
    let volume_specs = [
        ("data", Some(&spec.data)),
        ("datalog", spec.transaction_log.as_ref()),
    ];
    for (name, spec) in volume_specs {
        let Some(spec) = spec else { continue };
        let size = Quantity(spec.size.as_str().into());
        if spec.ephemeral {
            volumes.push(empty_volume(
                name,
                EmptyDirVolumeSource {
                    size_limit: Some(size),
                    medium: None,
                },
            ));
            continue;
        }
        let mut labels = claim_labels(cluster);
        if let Some(uid) = cluster.metadata.uid.as_ref().filter(|uid| !uid.is_empty()) {
            labels.insert("zookeeper.operator.io/cluster-uid".into(), uid.clone());
        }
        let modes = if spec.access_modes.is_empty() {
            vec!["ReadWriteOnce".into()]
        } else {
            spec.access_modes.clone()
        };
        let mode = if spec.volume_mode.is_empty() {
            "Filesystem"
        } else {
            &spec.volume_mode
        };
        claims.push(PersistentVolumeClaim {
            metadata: ObjectMeta {
                name: Some(name.into()),
                labels: Some(labels),
                ..ObjectMeta::default()
            },
            spec: Some(PersistentVolumeClaimSpec {
                access_modes: Some(modes),
                storage_class_name: spec.storage_class_name.clone(),
                volume_mode: Some(mode.into()),
                resources: Some(VolumeResourceRequirements {
                    requests: Some(BTreeMap::from([("storage".into(), size)])),
                    limits: None,
                }),
                ..PersistentVolumeClaimSpec::default()
            }),
            status: Some(PersistentVolumeClaimStatus::default()),
        });
    }
    (volumes, claims)
}

fn default_affinity(cluster: &ZookeeperCluster) -> Affinity {
    Affinity {
        pod_anti_affinity: Some(PodAntiAffinity {
            preferred_during_scheduling_ignored_during_execution: Some(vec![
                WeightedPodAffinityTerm {
                    weight: 100,
                    pod_affinity_term: PodAffinityTerm {
                        topology_key: "kubernetes.io/hostname".into(),
                        label_selector: Some(label_selector(cluster)),
                        ..PodAffinityTerm::default()
                    },
                },
            ]),
            ..PodAntiAffinity::default()
        }),
        ..Affinity::default()
    }
}

fn server_requirements(spec: &zk_api::ResourceRequirements) -> ResourceRequirements {
    fn quantities(spec: &BTreeMap<String, zk_api::Quantity>) -> Option<BTreeMap<String, Quantity>> {
        (!spec.is_empty()).then(|| {
            spec.iter()
                .map(|(name, value)| (name.clone(), Quantity(value.as_str().into())))
                .collect()
        })
    }
    ResourceRequirements {
        limits: quantities(&spec.limits),
        requests: quantities(&spec.requests),
        claims: nonempty(
            spec.claims
                .iter()
                .map(|claim| ResourceClaim {
                    name: claim.name.clone(),
                    request: (!claim.request.is_empty()).then(|| claim.request.clone()),
                })
                .collect(),
        ),
    }
}

fn jvm_flags(input: &BuildInput<'_>) -> String {
    let spec = &input.cluster.spec;
    let heap_bytes = if let Some(heap) = &spec.jvm.heap_size {
        heap.value()
    } else if let Some(limit) = spec.resources.limits.get("memory") {
        limit.value().wrapping_mul(70) / 100
    } else {
        1024 * 1024 * 1024
    };
    let heap_mib = (heap_bytes / (1024 * 1024)).max(256);
    let mut flags = format!("-Xms{heap_mib}m -Xmx{heap_mib}m -XX:+ExitOnOutOfMemoryError");
    if spec.client_auth.is_some() {
        write!(
            flags,
            " -Djava.security.auth.login.config=/client-auth/{JAAS_CONFIG_KEY} -Dzookeeper.superUser={JAAS_ADMIN_USER}",
        ).expect("formatting JVM flags");
    } else if !input.super_user_digest.is_empty() {
        flags.push_str(" -Dzookeeper.DigestAuthenticationProvider.superDigest=");
        flags.push_str(input.super_user_digest);
    }
    for option in &spec.jvm.extra_options {
        flags.push(' ');
        flags.push_str(option);
    }
    flags
}

fn bootstrap_script(tls: bool) -> String {
    let mut script = BOOTSTRAP.to_owned();
    if tls {
        script.push_str(
            r#"
# ZooKeeper's PEM keystore requires a PKCS#8 key and the certificate chain.
umask 077
openssl pkcs8 -topk8 -nocrypt -in /client-tls-secret/tls.key -out /client-tls/server.pem
cat /client-tls-secret/tls.crt >> /client-tls/server.pem
cp /client-tls-secret/ca.crt /client-tls/ca.crt"#,
        );
    }
    script
}

fn probes(input: &BuildInput<'_>) -> (Probe, Probe, Probe) {
    let spec = &input.cluster.spec;
    let admin_port = spec.config.admin_server.port;
    let (ruok, mut srvr) = if spec.config.admin_server.enabled.unwrap_or(true) {
        (
            format!(
                r#"curl -fsS http://127.0.0.1:{admin_port}/commands/ruok | grep -qE '"error"[[:space:]]*:[[:space:]]*null'"#
            ),
            format!(
                r#"curl -fsS http://127.0.0.1:{admin_port}/commands/srvr | grep -qE '"server_state"[[:space:]]*:[[:space:]]*"(leader|follower|observer)"'"#
            ),
        )
    } else {
        (
            format!(r#"printf 'ruok\n' | nc -w 2 127.0.0.1 {CLIENT_PORT} | grep -q imok"#),
            format!(
                r#"printf 'srvr\n' | nc -w 2 127.0.0.1 {CLIENT_PORT} | grep -qE "Mode: (leader|follower|observer)""#
            ),
        )
    };
    if spec.client_tls.is_some() {
        srvr.push_str(&format!(r#" && openssl s_client -brief -connect 127.0.0.1:{SECURE_CLIENT_PORT} -servername "$ZOOKEEPER_TLS_SERVER_NAME" -verify_hostname "$ZOOKEEPER_TLS_SERVER_NAME" -verify_return_error -CAfile /client-tls/ca.crt </dev/null >/dev/null 2>&1"#));
    }
    (
        probe(ruok.clone(), 5, 5, 60),
        probe(ruok, 10, 10, 3),
        probe(srvr, 10, 5, 3),
    )
}

fn probe(script: String, delay: i32, period: i32, failures: i32) -> Probe {
    Probe {
        exec: Some(ExecAction {
            command: Some(vec!["/bin/sh".into(), "-c".into(), script]),
        }),
        initial_delay_seconds: Some(delay),
        period_seconds: Some(period),
        timeout_seconds: Some(3),
        failure_threshold: Some(failures),
        ..Probe::default()
    }
}
