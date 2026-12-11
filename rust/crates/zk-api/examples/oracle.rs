use std::collections::HashSet;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use zk_api::{ZookeeperCluster, ZookeeperClusterList};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: String,
    input: Operation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    op: Kind,
    object: Box<RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    CrdCluster,
    CrdClusterList,
}

#[derive(Serialize)]
struct Response<'a, T> {
    id: &'a str,
    result: ResultBody<T>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum ResultBody<T> {
    Object(T),
    Error(&'static str),
}

fn respond<T: for<'de> Deserialize<'de> + Serialize>(
    id: &str,
    object: &RawValue,
    output: &mut impl Write,
) -> io::Result<()> {
    if !object.get().starts_with('{') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a CRD object",
        ));
    }
    let result = match serde_json::from_str::<T>(object.get()) {
        Ok(value) => ResultBody::Object(value),
        Err(_) => ResultBody::Error("invalid_crd_json"),
    };
    serde_json::to_writer(&mut *output, &Response { id, result })?;
    output.write_all(b"\n")
}

fn run(input: impl BufRead, mut output: impl Write) -> Result<(), Box<dyn std::error::Error>> {
    let mut seen = HashSet::new();
    for (index, line) in input.split(b'\n').enumerate() {
        let request: Request = serde_json::from_slice(&line?)
            .map_err(|error| format!("line {}: {error}", index + 1))?;
        if request.id.is_empty() || !seen.insert(request.id.clone()) {
            return Err(format!(
                "line {}: missing or duplicate id {:?}",
                index + 1,
                request.id
            )
            .into());
        }
        match request.input.op {
            Kind::CrdCluster => {
                respond::<ZookeeperCluster>(&request.id, &request.input.object, &mut output)?;
            }
            Kind::CrdClusterList => {
                respond::<ZookeeperClusterList>(&request.id, &request.input.object, &mut output)?;
            }
        }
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
