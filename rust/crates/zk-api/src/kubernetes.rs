use std::collections::BTreeMap;

use k8s_openapi::{
    api::core::v1::{Affinity, LocalObjectReference, Toleration, TopologySpreadConstraint},
    apimachinery::pkg::apis::meta::v1::{ListMeta, ObjectMeta, Time},
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::{
    Quantity,
    serde_compat::{default_on_null, is_default},
};

/// Core resource requirements with Go-compatible quantity serialization.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct ResourceRequirements {
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub limits: BTreeMap<String, Quantity>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub requests: BTreeMap<String, Quantity>,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub claims: Vec<ResourceClaim>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct ResourceClaim {
    #[serde(deserialize_with = "default_on_null")]
    pub name: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "String::is_empty"
    )]
    pub request: String,
}

/// The status condition uses `null` for the Go zero transition time.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Condition {
    #[serde(rename = "type", deserialize_with = "default_on_null")]
    pub type_: String,
    #[serde(deserialize_with = "default_on_null")]
    pub status: String,
    #[serde(
        deserialize_with = "default_on_null",
        skip_serializing_if = "is_default"
    )]
    pub observed_generation: i64,
    pub last_transition_time: Option<Time>,
    #[serde(deserialize_with = "default_on_null")]
    pub reason: String,
    #[serde(deserialize_with = "default_on_null")]
    pub message: String,
}

pub(crate) fn object_metadata<S: Serializer>(
    meta: &ObjectMeta,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut wire = metadata_fields::<S>(meta)?;
    if wire.get("generation").and_then(Value::as_i64) == Some(0) {
        wire.remove("generation");
    }
    wire.serialize(serializer)
}

pub(crate) fn list_metadata<S: Serializer>(
    meta: &ListMeta,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    metadata_fields::<S>(meta)?.serialize(serializer)
}

fn metadata_fields<S: Serializer>(
    meta: &impl Serialize,
) -> Result<BTreeMap<String, Value>, S::Error> {
    let mut fields = serde_json::to_value(meta)
        .and_then(serde_json::from_value::<BTreeMap<String, Value>>)
        .map_err(serde::ser::Error::custom)?;
    fields.retain(|_, value| {
        !value.as_str().is_some_and(str::is_empty)
            && !value.as_array().is_some_and(Vec::is_empty)
            && !value.as_object().is_some_and(serde_json::Map::is_empty)
    });
    Ok(fields)
}

pub(crate) fn pull_secrets<S: Serializer>(
    secrets: &[LocalObjectReference],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut wire = value::<S>(secrets)?;
    omit_empty_strings(&mut wire, &["name"]);
    wire.serialize(serializer)
}

pub(crate) fn tolerations<S: Serializer>(
    tolerations: &[Toleration],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut wire = value::<S>(tolerations)?;
    omit_empty_strings(&mut wire, &["key", "operator", "value", "effect"]);
    wire.serialize(serializer)
}

fn omit_empty_strings(wire: &mut Value, names: &[&str]) {
    for item in wire.as_array_mut().into_iter().flatten() {
        if let Some(fields) = item.as_object_mut() {
            fields.retain(|name, value| {
                !(names.contains(&name.as_str()) && value.as_str() == Some(""))
            });
        }
    }
}

pub(crate) fn affinity<S: Serializer>(
    affinity: &Option<Affinity>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut wire = value::<S>(affinity)?;
    omit_empty_selector_fields(&mut wire);
    wire.serialize(serializer)
}

pub(crate) fn topology_spread<S: Serializer>(
    constraints: &[TopologySpreadConstraint],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut wire = value::<S>(constraints)?;
    omit_empty_selector_fields(&mut wire);
    wire.serialize(serializer)
}

// k8s-openapi represents optional arrays as Option<Vec<_>> and will write Some([]).
// Go omits the empty optional arrays in the affinity and topology structs.
fn omit_empty_selector_fields(wire: &mut Value) {
    match wire {
        Value::Array(items) => items.iter_mut().for_each(omit_empty_selector_fields),
        Value::Object(fields) => {
            fields.retain(|key, value| match key.as_str() {
                "matchLabels" => !value.as_object().is_some_and(serde_json::Map::is_empty),
                "values"
                | "matchExpressions"
                | "matchFields"
                | "namespaces"
                | "matchLabelKeys"
                | "mismatchLabelKeys"
                | "preferredDuringSchedulingIgnoredDuringExecution"
                | "requiredDuringSchedulingIgnoredDuringExecution" => {
                    !value.as_array().is_some_and(Vec::is_empty)
                }
                _ => true,
            });
            fields.values_mut().for_each(omit_empty_selector_fields);
        }
        _ => {}
    }
}

fn value<S: Serializer>(value: impl Serialize) -> Result<Value, S::Error> {
    serde_json::to_value(value).map_err(serde::ser::Error::custom)
}
