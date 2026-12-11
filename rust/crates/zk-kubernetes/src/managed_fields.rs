use k8s_openapi::apimachinery::pkg::apis::meta::v1::{FieldsV1, ManagedFieldsEntry, ObjectMeta};
use serde_json::{Map, Value, json};

use crate::{Error, FIELD_MANAGER};

/// Move the manager's create fields under SSA before pruning fields on a later apply.
pub(crate) fn upgrade_patch(meta: &ObjectMeta) -> Result<Option<json_patch::Patch>, Error> {
    let Some(previous) = meta.managed_fields.as_ref() else {
        return Ok(None);
    };
    let matches = |entry: &ManagedFieldsEntry, operation: &str| {
        entry.manager.as_deref() == Some(FIELD_MANAGER)
            && entry.operation.as_deref() == Some(operation)
            && entry.subresource.as_deref().unwrap_or_default().is_empty()
    };
    let apply = previous.iter().position(|entry| matches(entry, "Apply"));
    let update = previous.iter().position(|entry| matches(entry, "Update"));
    let Some(target) = apply.or(update) else {
        return Ok(None);
    };
    if update.is_none() {
        return Ok(None);
    }

    let mut fields = previous.clone();
    fields[target].operation = Some("Apply".into());
    let mut target_fields = read_trie(&fields[target])?;
    if let Some(source) = fields
        .iter()
        .find(|entry| matches(entry, "Update") && entry.api_version == fields[target].api_version)
    {
        union(&mut target_fields, read_trie(source)?, false);
    }
    fields[target].fields_v1 = Some(FieldsV1(Value::Object(target_fields)));
    fields.retain(|entry| !matches(entry, "Update"));
    if fields == *previous {
        return Ok(None);
    }
    Ok(Some(serde_json::from_value(json!([
        { "op": "replace", "path": "/metadata/managedFields", "value": fields },
        { "op": "replace", "path": "/metadata/resourceVersion", "value": meta.resource_version.as_deref().unwrap_or_default() }
    ]))?))
}

fn read_trie(entry: &ManagedFieldsEntry) -> Result<Map<String, Value>, Error> {
    entry
        .fields_v1
        .as_ref()
        .and_then(|value| value.0.as_object())
        .cloned()
        .ok_or_else(|| {
            Error::Policy("failed to convert fields to set: missing FieldsV1 trie".into())
        })
}

/// An empty non-root node owns the path itself. With children, '.' carries
/// that same ownership alongside the children's independent field ownership.
fn union(target: &mut Map<String, Value>, source: Map<String, Value>, member: bool) {
    let owns_path = member && (target.is_empty() || source.is_empty());
    for (key, value) in source {
        let entry = target.entry(key);
        match entry {
            serde_json::map::Entry::Vacant(slot) => {
                slot.insert(value);
            }
            serde_json::map::Entry::Occupied(mut slot) => {
                let owns_member = slot.key() != ".";
                if let (Some(children), Value::Object(new_children)) =
                    (slot.get_mut().as_object_mut(), value)
                {
                    union(children, new_children, owns_member);
                }
            }
        }
    }
    if owns_path && !target.is_empty() {
        target.insert(".".into(), json!({}));
    }
}
