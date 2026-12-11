use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use zk_api::OperationStatus;

pub fn operation_active(operation: &OperationStatus) -> bool {
    !matches!(
        operation.phase.as_str(),
        "" | "None" | "Completed" | "Failed"
    )
}

pub fn normalize_operation(mut operation: OperationStatus) -> OperationStatus {
    if operation.type_.is_empty() {
        operation.type_ = "None".into();
    }
    if operation.phase.is_empty() {
        operation.phase = "None".into();
    }
    operation
}

pub fn start_operation(
    mut operation: OperationStatus,
    kind: &str,
    phase: &str,
    message: String,
    now: &Time,
) -> OperationStatus {
    if operation.type_ != kind
        || matches!(operation.phase.as_str(), "Completed" | "Failed" | "None")
    {
        operation.started_at = Some(now.clone());
        operation.completed_at = None;
        operation.progress.clear();
        operation.plan_hash.clear();
    }
    operation.type_ = kind.into();
    operation.phase = phase.into();
    operation.message = message;
    operation
}

pub fn wait_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if operation_active(&operation) {
        operation.message = message;
        return operation;
    }
    start_operation(operation, "None", "Planning", message, now)
}

pub fn completed_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if operation.phase != "Completed" || operation.message != message {
        operation.phase = "Completed".into();
        operation.message = message;
        operation.completed_at = Some(now.clone());
    }
    operation
}

pub fn failed_operation(
    mut operation: OperationStatus,
    message: String,
    now: &Time,
) -> OperationStatus {
    if operation.phase != "Failed" || operation.message != message {
        operation.phase = "Failed".into();
        operation.message = message;
        operation.completed_at = Some(now.clone());
    }
    operation
}

pub fn settle_operation(mut operation: OperationStatus, now: &Time) -> OperationStatus {
    match operation.phase.as_str() {
        "" | "None" | "Completed" => return operation,
        "Failed" if operation.message.is_empty() => {
            operation.message = "recovered from previous failure".into()
        }
        "Failed" => {
            operation.message = format!("recovered from previous failure: {}", operation.message)
        }
        _ if operation.message.is_empty() => operation.message = "operation completed".into(),
        _ => {}
    }
    operation.phase = "Completed".into();
    operation.completed_at = Some(now.clone());
    operation
}
