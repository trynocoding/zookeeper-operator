use std::collections::{BTreeMap, HashSet};
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use base64::{Engine, engine::general_purpose::STANDARD};
use ensemble_config::Member;
use k8s_openapi::{ByteString, api::core::v1::Service};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use zk_api::ZookeeperCluster;
use zk_build::{
    BuildInput, build_resources, config_hash, load_balancer_client_endpoints, render_config,
    render_config_maps, render_dynamic_seed, render_server_jaas, revision_input, seed_members,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: String,
    input: Box<RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    RenderConfig,
    RenderConfigMaps,
    HashConfig,
    RenderResources,
    LoadBalancerEndpoints,
    RenderJaas,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RenderInput {
    op: Operation,
    cluster: Box<RawValue>,
    cluster_domain: Option<String>,
    members: Option<Vec<MemberInput>>,
    jaas_secret_name: Option<String>,
    jaas_admin_hash: Option<String>,
    client_tls_ca_hash: Option<String>,
    super_user_digest: Option<String>,
    external_client: Option<String>,
    replicas: Option<i32>,
    disruption_floor: Option<i32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberInput {
    id: Option<i32>,
    host_b64: Option<String>,
    role_b64: Option<String>,
    quorum_port: Option<i32>,
    election_port: Option<i32>,
    client_port: Option<i32>,
    client_host_b64: Option<String>,
}

impl TryFrom<MemberInput> for Member {
    type Error = base64::DecodeError;

    fn try_from(input: MemberInput) -> Result<Self, Self::Error> {
        Ok(Self {
            id: input.id.unwrap_or_default(),
            host: STANDARD.decode(input.host_b64.unwrap_or_default())?,
            role: STANDARD.decode(input.role_b64.unwrap_or_default())?,
            quorum_port: input.quorum_port.unwrap_or_default(),
            election_port: input.election_port.unwrap_or_default(),
            client_port: input.client_port.unwrap_or_default(),
            client_host: STANDARD.decode(input.client_host_b64.unwrap_or_default())?,
        })
    }
}

fn evaluate(request: &RawValue) -> Result<Value, Box<dyn std::error::Error>> {
    #[derive(Deserialize)]
    struct Probe {
        op: Operation,
    }
    let op = serde_json::from_str::<Probe>(request.get())?.op;
    if matches!(op, Operation::RenderJaas) {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct JaasInput {
            #[serde(rename = "op")]
            _op: Operation,
            users_b64: Option<BTreeMap<String, Option<ByteString>>>,
            admin_password_b64: Option<ByteString>,
        }
        let input: JaasInput = serde_json::from_str(request.get())?;
        let users = input
            .users_b64
            .unwrap_or_default()
            .into_iter()
            .map(|(user, password)| (user, password.unwrap_or_default()))
            .collect();
        let result = render_server_jaas(&users, &input.admin_password_b64.unwrap_or_default().0);
        return Ok(match result {
            Ok(jaas) => json!({"jaas_b64":STANDARD.encode(jaas)}),
            Err(error) => json!({"error":error}),
        });
    }
    if matches!(op, Operation::LoadBalancerEndpoints) {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct EndpointsInput {
            #[serde(rename = "op")]
            _op: Operation,
            service: Service,
            client_port: Option<i32>,
        }
        let input: EndpointsInput = serde_json::from_str(request.get())?;
        return Ok(json!({"endpoints": load_balancer_client_endpoints(
            &input.service, input.client_port.unwrap_or_default()
        )}));
    }
    if matches!(op, Operation::HashConfig) {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct HashInput {
            #[serde(rename = "op")]
            _op: Operation,
            zoo_cfg_b64: String,
            logback_b64: String,
        }
        let input: HashInput = serde_json::from_str(request.get())?;
        let config = STANDARD.decode(input.zoo_cfg_b64)?;
        let logback = STANDARD.decode(input.logback_b64)?;
        return Ok(json!({"config_hash": config_hash(&config, &logback)}));
    }

    let input: RenderInput = serde_json::from_str(request.get())?;
    let cluster: ZookeeperCluster = serde_json::from_str(input.cluster.get())?;
    let members = if let Some(members) = input.members {
        members
            .into_iter()
            .map(Member::try_from)
            .collect::<Result<Vec<_>, _>>()?
    } else {
        seed_members(
            &cluster,
            input.cluster_domain.as_deref().unwrap_or_default(),
        )
    };
    if matches!(input.op, Operation::RenderResources) {
        return match build_resources(&BuildInput {
            cluster: &cluster,
            seed: &members,
            cluster_domain: input.cluster_domain.as_deref().unwrap_or_default(),
            jaas_secret_name: input.jaas_secret_name.as_deref().unwrap_or_default(),
            jaas_admin_hash: input.jaas_admin_hash.as_deref().unwrap_or_default(),
            client_tls_ca_hash: input.client_tls_ca_hash.as_deref().unwrap_or_default(),
            super_user_digest: input.super_user_digest.as_deref().unwrap_or_default(),
            external_client: input.external_client.as_deref().unwrap_or_default(),
            replicas: input.replicas.unwrap_or(cluster.spec.replicas),
            disruption_floor: input.disruption_floor.unwrap_or_default(),
        }) {
            Ok(resources) => {
                let template = &resources
                    .stateful_set
                    .spec
                    .as_ref()
                    .ok_or("missing StatefulSet spec")?
                    .template;
                let script = &template
                    .spec
                    .as_ref()
                    .ok_or("missing Pod spec")?
                    .init_containers
                    .as_deref()
                    .ok_or("missing init containers")?[0]
                    .args
                    .as_deref()
                    .ok_or("missing init args")?[0];
                let mut wire = serde_json::to_value(&resources)?;
                wire["revision_input_b64"] = json!(STANDARD.encode(revision_input(template)?));
                wire["init_script_b64"] = json!(STANDARD.encode(script));
                let data = resources
                    .static_config
                    .data
                    .as_ref()
                    .ok_or("missing static config data")?;
                wire["zoo_cfg_b64"] = json!(STANDARD.encode(&data["zoo.cfg"]));
                wire["logback_b64"] = json!(STANDARD.encode(&data["logback.xml"]));
                wire["dynamic_seed_b64"] = json!(STANDARD.encode(render_dynamic_seed(&members)));
                Ok(wire)
            }
            Err(zk_build::BuildError::Config(error)) => Ok(render_error(error)),
            Err(error) => Err(error.into()),
        };
    }
    let result = if matches!(input.op, Operation::RenderConfigMaps) {
        match render_config_maps(
            &cluster,
            &members,
            input.jaas_secret_name.as_deref().unwrap_or_default(),
        ) {
            Ok(config) => {
                json!({"dynamic": config.dynamic, "static_config": config.static_config, "config_hash": config.config_hash})
            }
            Err(error) => render_error(error),
        }
    } else {
        match render_config(&cluster, &members) {
            Ok(config) => json!({
                "zoo_cfg_b64": STANDARD.encode(config.zoo_cfg), "logback_b64": STANDARD.encode(config.logback),
                "dynamic_seed_b64": STANDARD.encode(config.dynamic_seed), "config_hash": config.hash,
            }),
            Err(error) => render_error(error),
        }
    };
    Ok(result)
}

fn render_error(error: impl std::fmt::Display) -> Value {
    json!({"error": {"message_b64": STANDARD.encode(error.to_string())}})
}

fn run(input: impl BufRead, mut output: impl Write) -> Result<(), Box<dyn std::error::Error>> {
    let mut seen = HashSet::new();
    for (index, line) in input.split(b'\n').enumerate() {
        let request: Request = serde_json::from_slice(&line?)
            .map_err(|error| format!("line {}: {error}", index + 1))?;
        if request.id.is_empty() || seen.contains(&request.id) {
            return Err(format!(
                "line {}: missing or duplicate id {:?}",
                index + 1,
                request.id
            )
            .into());
        }
        let result =
            evaluate(&request.input).map_err(|error| format!("case {:?}: {error}", request.id))?;
        serde_json::to_writer(&mut output, &json!({"id": request.id, "result": result}))?;
        output.write_all(b"\n")?;
        seen.insert(request.id);
    }
    if seen.is_empty() {
        return Err("no requests".into());
    }
    output.flush()?;
    Ok(())
}

fn main() -> ExitCode {
    match run(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
