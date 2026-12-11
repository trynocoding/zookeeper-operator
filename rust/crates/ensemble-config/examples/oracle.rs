use std::collections::HashSet;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use base64::{Engine, engine::general_purpose::STANDARD};
use ensemble_config::{Member, ParseError, parse_config};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: String,
    input: Operation,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    ParseConfig { raw_b64: String },
    ServerLine { member: MemberInput },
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

    fn try_from(member: MemberInput) -> Result<Self, Self::Error> {
        Ok(Self {
            id: member.id.unwrap_or_default(),
            host: STANDARD.decode(member.host_b64.unwrap_or_default())?,
            role: STANDARD.decode(member.role_b64.unwrap_or_default())?,
            quorum_port: member.quorum_port.unwrap_or_default(),
            election_port: member.election_port.unwrap_or_default(),
            client_port: member.client_port.unwrap_or_default(),
            client_host: STANDARD.decode(member.client_host_b64.unwrap_or_default())?,
        })
    }
}

fn evaluate(op: Operation) -> Result<Value, base64::DecodeError> {
    match op {
        Operation::ServerLine { member } => {
            let member = Member::try_from(member)?;
            Ok(json!({"server_line_b64": STANDARD.encode(member.server_line())}))
        }
        Operation::ParseConfig { raw_b64 } => {
            let raw = STANDARD.decode(raw_b64)?;
            Ok(match parse_config(&raw) {
                Ok(config) => {
                    let members: Vec<_> = config
                        .members
                        .iter()
                        .map(|member| {
                            json!({
                                "id": member.id,
                                "host_b64": STANDARD.encode(&member.host),
                                "role_b64": STANDARD.encode(&member.role),
                                "quorum_port": member.quorum_port,
                                "election_port": member.election_port,
                                "client_port": member.client_port,
                                "client_host_b64": STANDARD.encode(&member.client_host),
                                "server_line_b64": STANDARD.encode(member.server_line()),
                            })
                        })
                        .collect();
                    json!({"config": {
                        "raw_b64": STANDARD.encode(config.raw),
                        "version": config.version.to_string(),
                        "members": members,
                    }})
                }
                Err(error) => json!({"error": {
                    "kind": error_kind(&error),
                    "message_b64": STANDARD.encode(error.to_string()),
                }}),
            })
        }
    }
}

fn error_kind(error: &ParseError) -> &'static str {
    match error {
        ParseError::NoDynamicConfig => "no_dynamic_config",
        ParseError::InvalidConfigVersion(_) => "invalid_config_version",
        ParseError::DuplicateMemberId(_) => "duplicate_member_id",
        ParseError::InvalidMemberId(_) => "invalid_member_id",
        ParseError::InvalidServerAddress(_) => "invalid_server_address",
        ParseError::InvalidPort { .. } => "invalid_port",
        ParseError::InvalidRole { .. } => "invalid_role",
    }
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
            evaluate(request.input).map_err(|error| format!("case {:?}: {error}", request.id))?;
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
