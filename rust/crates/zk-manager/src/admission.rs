use bytes::Bytes;
use http::{Request, Response, StatusCode, header::CONTENT_TYPE};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zk_api::{StorageVolumeSpec, ZookeeperCluster, ZookeeperClusterSpec};
use zk_build::{client_port, render_zoo_cfg, validate_jvm_options};
use zk_pki::{dns1035_label_error, dns1123_subdomain_error};

pub const PATH: &str = "/validate-zookeeper-operator-io-v1alpha1-zookeepercluster";
const MAX_BODY: usize = 7 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Review {
    api_version: Option<String>,
    kind: Option<String>,
    request: Option<AdmissionRequest>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct AdmissionRequest {
    uid: String,
    operation: String,
    object: Option<Value>,
    old_object: Option<Value>,
}

#[derive(Serialize)]
struct Cause {
    reason: &'static str,
    message: String,
    field: String,
}

impl Cause {
    fn invalid(field: &str, value: impl Serialize, detail: impl AsRef<str>) -> Self {
        let value = serde_json::to_string(&value).expect("Kubernetes field is JSON serializable");
        Self::new(
            field,
            "FieldValueInvalid",
            format!("Invalid value: {value}: {}", detail.as_ref()),
        )
    }

    fn forbidden(field: &str, detail: impl AsRef<str>) -> Self {
        Self::new(
            field,
            "FieldValueForbidden",
            format!("Forbidden: {}", detail.as_ref()),
        )
    }

    fn new(field: &str, reason: &'static str, message: String) -> Self {
        Self {
            reason,
            message,
            field: field.into(),
        }
    }
}

pub async fn serve(request: Request<Incoming>) -> Response<Full<Bytes>> {
    if request.uri().path() != PATH {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Full::new(Bytes::from_static(b"404 page not found\n")))
            .unwrap();
    }
    let media = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let body = Limited::new(request.into_body(), MAX_BODY - 1)
        .collect()
        .await;
    let response = match body {
        Ok(body) => evaluate(&media, &body.to_bytes()),
        Err(error) if error.is::<http_body_util::LengthLimitError>() => error_review(
            413,
            format!("request entity is too large; limit is {MAX_BODY} bytes"),
        ),
        Err(error) => error_review(400, error.to_string()),
    };
    let mut output = serde_json::to_vec(&response).expect("AdmissionReview is JSON serializable");
    output.push(b'\n');
    Response::builder()
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(output)))
        .unwrap()
}

pub fn evaluate(media: &str, body: &[u8]) -> Value {
    if body.is_empty() {
        return error_review(400, "request body is empty".into());
    }
    if media != "application/json" {
        return error_review(
            400,
            format!("contentType={media}, expected application/json"),
        );
    }
    let review: Review = match serde_json::from_slice(body) {
        Ok(review) => review,
        Err(error) => return error_review(400, error.to_string()),
    };
    let version = review
        .api_version
        .as_deref()
        .unwrap_or("admission.k8s.io/v1");
    if !matches!(version, "admission.k8s.io/v1" | "admission.k8s.io/v1beta1")
        || review
            .kind
            .as_deref()
            .is_some_and(|kind| kind != "AdmissionReview")
    {
        return error_review(400, "expected an AdmissionReview".into());
    }
    let request = review.request.unwrap_or_default();
    let status = admission_status(&request)
        .unwrap_or_else(|message| json!({"metadata":{},"code":400,"message":message}));
    json!({"apiVersion":version,"kind":"AdmissionReview","response":{
        "uid":request.uid,"allowed":status["code"] == 200,"status":status
    }})
}

fn error_review(code: u16, message: String) -> Value {
    json!({"response":{"uid":"","allowed":false,"status":{"metadata":{},"code":code,"message":message}}})
}

fn admission_status(request: &AdmissionRequest) -> Result<Value, String> {
    let mut causes = Vec::new();
    let name = match request.operation.as_str() {
        "CONNECT" => "",
        "DELETE" => {
            decode_cluster(&request.old_object)?;
            ""
        }
        "CREATE" => {
            let cluster = decode_cluster(&request.object)?;
            let name = cluster.metadata.name.unwrap_or_default();
            if name.len() > 54 {
                causes.push(Cause::new(
                    "metadata.name",
                    "FieldValueTooLong",
                    "Too long: may not be more than 54 bytes".into(),
                ));
            }
            if let Some(detail) = dns_detail(&name, 63, dns1035_label_error) {
                causes.push(Cause::invalid("metadata.name", &name, detail));
            }
            validate_spec(&cluster.spec, &mut causes);
            return Ok(status(&name, causes));
        }
        "UPDATE" => {
            let new = decode_cluster(&request.object)?;
            let old = decode_cluster(&request.old_object)?;
            if !semantic_spec_eq(&old.spec, &new.spec) {
                validate_spec(&new.spec, &mut causes);
                immutable(&old.spec, &new.spec, &mut causes);
            }
            return Ok(status(
                new.metadata.name.as_deref().unwrap_or_default(),
                causes,
            ));
        }
        operation => return Err(format!("unknown operation {operation:?}")),
    };
    Ok(status(name, causes))
}

fn decode_cluster(raw: &Option<Value>) -> Result<ZookeeperCluster, String> {
    let raw = raw
        .as_ref()
        .ok_or_else(|| "there is no content to decode".to_owned())?;
    serde_json::from_value(raw.clone()).map_err(|error| error.to_string())
}

fn status(name: &str, causes: Vec<Cause>) -> Value {
    if causes.is_empty() {
        return json!({"metadata":{},"code":200});
    }
    let mut errors = Vec::new();
    for cause in &causes {
        let message = format!("{}: {}", cause.field, cause.message);
        if !errors.contains(&message) {
            errors.push(message);
        }
    }
    let error = if errors.len() == 1 {
        errors.remove(0)
    } else {
        format!("[{}]", errors.join(", "))
    };
    json!({"metadata":{},"code":422,"status":"Failure","reason":"Invalid",
        "message":format!("ZookeeperCluster.zookeeper.operator.io {name:?} is invalid: {error}"),
        "details":{"group":"zookeeper.operator.io","kind":"ZookeeperCluster","name":name,"causes":causes}
    })
}

fn dns_detail(value: &str, max: usize, check: fn(&str) -> Option<&'static str>) -> Option<String> {
    match (value.len() > max, check(value)) {
        (false, None) => None,
        (false, Some(reason)) => Some(reason.into()),
        (true, None) => Some(format!("must be no more than {max} characters")),
        (true, Some(reason)) => Some(format!("must be no more than {max} characters; {reason}")),
    }
}

fn check_secret(field: &str, name: &str, causes: &mut Vec<Cause>) {
    if let Some(detail) = dns_detail(name, 253, dns1123_subdomain_error) {
        causes.push(Cause::invalid(field, name, detail));
    }
}

fn validate_spec(spec: &ZookeeperClusterSpec, causes: &mut Vec<Cause>) {
    let config = &spec.config;
    for (i, secret) in spec.image_pull_secrets.iter().enumerate() {
        check_secret(
            &format!("spec.imagePullSecrets[{i}].name"),
            &secret.name,
            causes,
        );
    }
    let admin = config.admin_server.enabled.unwrap_or(true);
    let metrics = config.metrics.enabled.unwrap_or(true);
    if let Some(tls) = &spec.client_tls {
        check_secret("spec.clientTLS.secretName", &tls.secret_name, causes);
        if !admin {
            causes.push(Cause::forbidden(
                "spec.config.adminServer.enabled",
                "client TLS requires the AdminServer for member observation",
            ));
        }
    }
    if let Some(auth) = &spec.client_auth {
        check_secret(
            "spec.clientAuth.usersSecretName",
            &auth.users_secret_name,
            causes,
        );
    }
    let cluster = ZookeeperCluster {
        spec: spec.clone(),
        ..Default::default()
    };
    let reserved_port = |port| matches!(port, 2181 | 2888 | 3888) || port == client_port(&cluster);
    if admin && reserved_port(config.admin_server.port) {
        causes.push(Cause::invalid(
            "spec.config.adminServer.port",
            config.admin_server.port,
            "enabled AdminServer port conflicts with a ZooKeeper port",
        ));
    }
    if metrics && reserved_port(config.metrics.port) {
        causes.push(Cause::invalid(
            "spec.config.metrics.port",
            config.metrics.port,
            "enabled metrics port conflicts with a ZooKeeper port",
        ));
    }
    if admin && metrics && config.admin_server.port == config.metrics.port {
        causes.push(Cause::invalid(
            "spec.config",
            config,
            "AdminServer and metrics must use different ports",
        ));
    }
    if let Err(error) = render_zoo_cfg(&cluster) {
        let error = error.to_string();
        let cause = if error.contains("config.extra") {
            Cause::invalid("spec.config.extra", &config.extra, error)
        } else if error.contains("4lw") {
            Cause::invalid(
                "spec.config.fourLetterWordWhitelist",
                &config.four_letter_word_whitelist,
                error,
            )
        } else if error.contains("autopurge") {
            Cause::invalid("spec.config.autopurge", &config.autopurge, error)
        } else {
            Cause::invalid("spec.config", config, error)
        };
        causes.push(cause);
    }
    if let Err(error) = validate_jvm_options(&spec.jvm.extra_options) {
        causes.push(Cause::forbidden("spec.jvm.extraOptions", error.to_string()));
    }
    let observability = &spec.observability.metrics;
    if observability.service_monitor || observability.prometheus_rule {
        causes.push(Cause::invalid(
            "spec.observability.metrics",
            observability,
            "ServiceMonitor and PrometheusRule are not implemented",
        ));
    }
    if spec.operation.paused && spec.operation.stopped {
        causes.push(Cause::invalid(
            "spec.operation",
            &spec.operation,
            "paused and stopped cannot both be enabled",
        ));
    }
    if spec.operation.stopped
        && (spec.storage.data.ephemeral
            || spec
                .storage
                .transaction_log
                .as_ref()
                .is_some_and(|volume| volume.ephemeral))
    {
        causes.push(Cause::invalid(
            "spec.operation.stopped",
            true,
            "stopping requires persistent data and transaction logs",
        ));
    }
    let admin_type = &spec.services.admin.type_;
    if !admin_type.is_empty() && admin_type != "ClusterIP" {
        causes.push(Cause::invalid(
            "spec.services.admin.type",
            admin_type,
            "AdminServer must use a ClusterIP service",
        ));
    }
}

fn immutable(old: &ZookeeperClusterSpec, new: &ZookeeperClusterSpec, causes: &mut Vec<Cause>) {
    if old.client_tls.is_some() != new.client_tls.is_some() {
        causes.push(Cause::forbidden(
            "spec.clientTLS",
            "client TLS mode is immutable",
        ));
    }
    if old.client_auth.is_some() != new.client_auth.is_some() {
        causes.push(Cause::forbidden(
            "spec.clientAuth",
            "client authentication mode is immutable",
        ));
    }
    volume_immutable(
        "spec.storage.data",
        &old.storage.data,
        &new.storage.data,
        causes,
    );
    let path = "spec.storage.transactionLog";
    match (&old.storage.transaction_log, &new.storage.transaction_log) {
        (Some(old), Some(new)) => volume_immutable(path, old, new, causes),
        (None, None) => {}
        _ => causes.push(Cause::invalid(
            path,
            &new.storage.transaction_log,
            "transaction log volume layout is immutable",
        )),
    }
}

fn volume_immutable(
    path: &str,
    old: &StorageVolumeSpec,
    new: &StorageVolumeSpec,
    causes: &mut Vec<Cause>,
) {
    if !old.size.same_amount(&new.size)
        || old.access_modes != new.access_modes
        || old.volume_mode != new.volume_mode
        || old.ephemeral != new.ephemeral
    {
        causes.push(Cause::invalid(
            path,
            new,
            "volume size, access modes, volume mode and storage type are immutable",
        ));
    }
    if old.storage_class_name != new.storage_class_name {
        causes.push(Cause::invalid(
            &format!("{path}.storageClassName"),
            &new.storage_class_name,
            "storageClassName is immutable",
        ));
    }
}

fn semantic_spec_eq(old: &ZookeeperClusterSpec, new: &ZookeeperClusterSpec) -> bool {
    if old == new {
        return true;
    }
    let mut old = old.clone();
    if old.storage.data.size.same_amount(&new.storage.data.size) {
        old.storage.data.size = new.storage.data.size.clone();
    }
    if let (Some(old), Some(new)) = (
        &mut old.storage.transaction_log,
        &new.storage.transaction_log,
    ) && old.size.same_amount(&new.size)
    {
        old.size = new.size.clone();
    }
    old == *new
}
