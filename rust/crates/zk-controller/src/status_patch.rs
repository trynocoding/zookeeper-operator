use serde_json::{Map, Value, json};
use zk_api::{ZookeeperCluster, ZookeeperClusterStatus};

/// Merge-patch body for the /status subresource of the object used to decide the action.
pub fn status_patch(
    cluster: &ZookeeperCluster,
    status: &ZookeeperClusterStatus,
    require_version: bool,
) -> Result<Value, StatusPatchError> {
    let mut patch = Map::new();
    if require_version {
        let version = cluster
            .metadata
            .resource_version
            .as_deref()
            .filter(|version| !version.is_empty())
            .ok_or(StatusPatchError::MissingResourceVersion)?;
        patch.insert("metadata".into(), json!({"resourceVersion": version}));
    }
    let before = serde_json::to_value(&cluster.status)?;
    let after = serde_json::to_value(status)?;
    if let Some(delta) = merge_delta(&before, &after) {
        patch.insert("status".into(), delta);
    }
    Ok(Value::Object(patch))
}

fn merge_delta(before: &Value, after: &Value) -> Option<Value> {
    if before == after {
        return None;
    }
    let (Some(before), Some(after)) = (before.as_object(), after.as_object()) else {
        return Some(after.clone());
    };
    let mut diff = Map::new();
    for key in before.keys() {
        if !after.contains_key(key) {
            diff.insert(key.clone(), Value::Null);
        }
    }
    for (key, value) in after {
        let change = match before.get(key) {
            Some(old) => merge_delta(old, value),
            None => Some(value.clone()),
        };
        if let Some(change) = change {
            diff.insert(key.clone(), change);
        }
    }
    Some(Value::Object(diff))
}

#[derive(Debug)]
pub enum StatusPatchError {
    MissingResourceVersion,
    Serialization(serde_json::Error),
}

impl From<serde_json::Error> for StatusPatchError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialization(error)
    }
}

impl std::fmt::Display for StatusPatchError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingResourceVersion => {
                out.write_str("cannot use OptimisticLock without a resource version")
            }
            Self::Serialization(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for StatusPatchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MissingResourceVersion => None,
            Self::Serialization(error) => Some(error),
        }
    }
}
