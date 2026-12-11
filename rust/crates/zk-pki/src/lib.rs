mod certificate;
mod cluster;
mod options;

pub use certificate::{CA_CERT, CA_KEY, TLS_CERT, TLS_KEY, new_root_material, not_after};
pub use cluster::{Certificates, file_error};
pub use options::{Options, Policy};
pub use options::{
    service_error as dns1035_label_error, subdomain_error as dns1123_subdomain_error,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("{}", api_message(.0))]
    Api(#[from] kube::Error),
    #[error(transparent)]
    Signing(#[from] rcgen::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

fn api_message(error: &kube::Error) -> String {
    match error {
        kube::Error::Api(status) => status.message.clone(),
        _ => error.to_string(),
    }
}

impl Error {
    fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    fn is_write_conflict(&self) -> bool {
        matches!(self, Self::Api(kube::Error::Api(status))
            if status.code == 409 && matches!(status.reason.as_str(), "Conflict" | "AlreadyExists"))
    }
}
