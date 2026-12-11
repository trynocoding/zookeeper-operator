use std::{fmt::Write as _, io};

use k8s_openapi::api::core::v1::PodTemplateSpec;
use serde::{
    Serialize, Serializer,
    ser::{Error as _, SerializeMap, SerializeSeq},
};
use serde_json::{Value, ser::Formatter};
use sha2::{Digest, Sha256};

pub const REVISION_ANNOTATION: &str = "zookeeper.operator.io/revision";

pub fn short_hash(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(16);
    for byte in &Sha256::digest(bytes)[..8] {
        write!(result, "{byte:02x}").expect("formatting a SHA-256 digest");
    }
    result
}

/// Returns the revision hash input for a rendered template, before API defaulting.
pub fn revision_input(template: &PodTemplateSpec) -> Result<Vec<u8>, serde_json::Error> {
    let mut wire = serde_json::to_value(template)?;
    omit_empty_pull_secret_names(&mut wire);
    if let Some(annotations) = wire
        .pointer_mut("/metadata/annotations")
        .and_then(Value::as_object_mut)
    {
        annotations.remove(REVISION_ANNOTATION);
    }
    let mut bytes = Vec::new();
    Ordered {
        value: &wire,
        fields: TEMPLATE,
    }
    .serialize(&mut serde_json::Serializer::with_formatter(
        &mut bytes, GoStrings,
    ))?;
    Ok(bytes)
}

pub(crate) fn omit_empty_pull_secret_names(template: &mut Value) {
    if let Some(secrets) = template
        .pointer_mut("/spec/imagePullSecrets")
        .and_then(Value::as_array_mut)
    {
        for secret in secrets {
            if secret.get("name").and_then(Value::as_str) == Some("")
                && let Some(fields) = secret.as_object_mut()
            {
                fields.remove("name");
            }
        }
    }
}

struct GoStrings;

impl Formatter for GoStrings {
    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut start = 0;
        for (index, ch) in fragment.char_indices() {
            let escape = match ch {
                '<' => b"\\u003c",
                '>' => b"\\u003e",
                '&' => b"\\u0026",
                '\u{2028}' => b"\\u2028",
                '\u{2029}' => b"\\u2029",
                _ => continue,
            };
            writer.write_all(&fragment.as_bytes()[start..index])?;
            writer.write_all(escape)?;
            start = index + ch.len_utf8();
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }
}

type Fields = &'static [(&'static str, FieldOrder)];

#[derive(Clone, Copy)]
enum FieldOrder {
    // Maps use Go's lexical key order, which is also serde_json's default.
    Leaf,
    Struct(Fields),
}

struct Ordered<'a> {
    value: &'a Value,
    fields: Fields,
}

impl Serialize for Ordered<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(items) = self.value.as_array() {
            let mut seq = serializer.serialize_seq(Some(items.len()))?;
            for value in items {
                seq.serialize_element(&Self {
                    value,
                    fields: self.fields,
                })?;
            }
            return seq.end();
        }
        let object = self
            .value
            .as_object()
            .ok_or_else(|| S::Error::custom("expected revision struct"))?;
        let mut map = serializer.serialize_map(Some(object.len()))?;
        let mut written = 0;
        for &(key, order) in self.fields {
            if let Some(value) = object.get(key) {
                match order {
                    FieldOrder::Leaf => map.serialize_entry(key, value)?,
                    FieldOrder::Struct(fields) => {
                        map.serialize_entry(key, &Self { value, fields })?
                    }
                }
                written += 1;
            }
        }
        if written != object.len() {
            let unexpected = object
                .keys()
                .find(|key| !self.fields.iter().any(|(field, _)| field == key));
            return Err(S::Error::custom(format!(
                "missing Go revision field order for {unexpected:?}"
            )));
        }
        map.end()
    }
}

macro_rules! fields {
    ($($name:literal $(: $nested:ident)?),* $(,)?) => {
        &[$(($name, fields!(@order $($nested)?))),*]
    };
    (@order) => { FieldOrder::Leaf };
    (@order $nested:ident) => { FieldOrder::Struct($nested) };
}

// Go encoding/json preserves struct declaration order, including inlined fields.
// This is the rendered subset of the Kubernetes v0.34.1 PodTemplateSpec schema.
// Extend the corresponding order when the builder starts emitting a new field.
const TEMPLATE: Fields = fields!["metadata": METADATA, "spec": POD];
const METADATA: Fields = fields!["labels", "annotations"];
const POD: Fields = fields![
    "volumes": VOLUME, "initContainers": CONTAINER, "containers": CONTAINER,
    "terminationGracePeriodSeconds", "nodeSelector", "automountServiceAccountToken",
    "securityContext": POD_SECURITY, "imagePullSecrets", "affinity": AFFINITY,
    "tolerations": TOLERATION, "priorityClassName", "topologySpreadConstraints": TOPOLOGY_SPREAD,
];
const VOLUME: Fields =
    fields!["name", "emptyDir": EMPTY_DIR, "secret": SECRET, "configMap": CONFIG_MAP];
const EMPTY_DIR: Fields = fields!["medium", "sizeLimit"];
const SECRET: Fields = fields!["secretName", "items": KEY_TO_PATH, "defaultMode"];
const KEY_TO_PATH: Fields = fields!["key", "path"];
const CONFIG_MAP: Fields = fields!["name"];
const CONTAINER: Fields = fields![
    "name", "image", "command", "args", "ports": PORT, "env": ENV, "resources": RESOURCES,
    "volumeMounts": MOUNT, "livenessProbe": PROBE, "readinessProbe": PROBE, "startupProbe": PROBE,
    "imagePullPolicy", "securityContext": CONTAINER_SECURITY,
];
const PORT: Fields = fields!["name", "containerPort"];
const ENV: Fields = fields!["name", "value"];
const RESOURCES: Fields = fields!["limits", "requests", "claims": CLAIM];
const CLAIM: Fields = fields!["name", "request"];
const MOUNT: Fields = fields!["name", "readOnly", "mountPath"];
const PROBE: Fields = fields![
    "exec",
    "initialDelaySeconds",
    "timeoutSeconds",
    "periodSeconds",
    "failureThreshold",
];
const CONTAINER_SECURITY: Fields = fields![
    "capabilities",
    "runAsNonRoot",
    "readOnlyRootFilesystem",
    "allowPrivilegeEscalation",
];
const POD_SECURITY: Fields = fields![
    "runAsUser",
    "runAsGroup",
    "runAsNonRoot",
    "fsGroup",
    "fsGroupChangePolicy",
    "seccompProfile",
];
const AFFINITY: Fields = fields![
    "nodeAffinity": NODE_AFFINITY, "podAffinity": POD_AFFINITY, "podAntiAffinity": POD_AFFINITY,
];
const NODE_AFFINITY: Fields = fields![
    "requiredDuringSchedulingIgnoredDuringExecution": NODE_SELECTOR,
    "preferredDuringSchedulingIgnoredDuringExecution": PREFERRED_SCHEDULING_TERM,
];
const PREFERRED_SCHEDULING_TERM: Fields = fields!["weight", "preference": NODE_SELECTOR_TERM];
const NODE_SELECTOR: Fields = fields!["nodeSelectorTerms": NODE_SELECTOR_TERM];
const NODE_SELECTOR_TERM: Fields =
    fields!["matchExpressions": REQUIREMENT, "matchFields": REQUIREMENT];
const POD_AFFINITY: Fields = fields![
    "requiredDuringSchedulingIgnoredDuringExecution": POD_AFFINITY_TERM,
    "preferredDuringSchedulingIgnoredDuringExecution": WEIGHTED_POD_AFFINITY_TERM,
];
const WEIGHTED_POD_AFFINITY_TERM: Fields = fields!["weight", "podAffinityTerm": POD_AFFINITY_TERM];
const POD_AFFINITY_TERM: Fields = fields![
    "labelSelector": SELECTOR, "namespaces", "topologyKey", "namespaceSelector": SELECTOR,
    "matchLabelKeys", "mismatchLabelKeys",
];
const SELECTOR: Fields = fields!["matchLabels", "matchExpressions": REQUIREMENT];
const REQUIREMENT: Fields = fields!["key", "operator", "values"];
const TOLERATION: Fields = fields!["key", "operator", "value", "effect", "tolerationSeconds"];
const TOPOLOGY_SPREAD: Fields = fields![
    "maxSkew", "topologyKey", "whenUnsatisfiable", "labelSelector": SELECTOR, "minDomains",
    "nodeAffinityPolicy", "nodeTaintsPolicy", "matchLabelKeys",
];
