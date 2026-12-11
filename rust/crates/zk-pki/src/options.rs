use std::{collections::BTreeMap, path::PathBuf};

use ensemble_config::GoQuoted;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use time::Duration;

use crate::Error;

const RELEASE_NAME: &str = "meta.helm.sh/release-name";
const RELEASE_NAMESPACE: &str = "meta.helm.sh/release-namespace";

#[derive(Clone, Copy)]
pub struct Policy {
    pub ca_days: i64,
    pub serving_days: i64,
    pub renew_before_days: i64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            ca_days: 36_500,
            serving_days: 3_650,
            renew_before_days: 90,
        }
    }
}

impl Policy {
    pub fn validate(self) -> Result<(), Error> {
        if self.ca_days > 100_000
            || self.renew_before_days <= 0
            || self.renew_before_days >= self.serving_days
            || self.serving_days >= self.ca_days
        {
            return Err(Error::invalid(
                "require 0 < renew-before-days < serving-validity-days < ca-validity-days <= 100000",
            ));
        }
        Ok(())
    }

    pub(crate) fn ca_lifetime(self) -> Duration {
        Duration::days(self.ca_days)
    }

    pub(crate) fn serving_lifetime(self) -> Duration {
        Duration::days(self.serving_days)
    }
}

pub struct Options {
    pub namespace: String,
    pub service: String,
    pub serving_secret: String,
    pub signing_secret: String,
    pub configuration: String,
    pub webhook: String,
    pub release: String,
    pub ca_file: Option<PathBuf>,
    pub force: bool,
    pub policy: Policy,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            namespace: "zookeeper-operator-system".into(),
            service: "zookeeper-operator-webhook-service".into(),
            serving_secret: "zookeeper-operator-webhook-cert".into(),
            signing_secret: String::new(),
            configuration: "zookeeper-operator-validating-webhook-configuration".into(),
            webhook: "zookeepercluster-validate.zookeeper.operator.io".into(),
            release: String::new(),
            ca_file: None,
            force: false,
            policy: Policy::default(),
        }
    }
}

impl Options {
    pub fn resolve_signing_name(&mut self) {
        if self.signing_secret.is_empty() {
            self.signing_secret = format!("{}-ca", self.serving_secret);
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        for (field, value, max, reason) in [
            (
                "namespace",
                self.namespace.as_str(),
                63,
                namespace_error as fn(&str) -> Option<&'static str>,
            ),
            ("service", self.service.as_str(), 63, service_error),
            (
                "serving Secret",
                self.serving_secret.as_str(),
                253,
                subdomain_error,
            ),
            (
                "signing Secret",
                self.signing_secret.as_str(),
                253,
                subdomain_error,
            ),
            (
                "webhook configuration",
                self.configuration.as_str(),
                253,
                subdomain_error,
            ),
            ("webhook", self.webhook.as_str(), 253, subdomain_error),
        ] {
            if value.len() > max {
                return Err(Error::invalid(format!(
                    "invalid {field} {}: must be no more than {max} characters",
                    GoQuoted(value.as_bytes())
                )));
            }
            if let Some(reason) = reason(value) {
                return Err(Error::invalid(format!(
                    "invalid {field} {}: {reason}",
                    GoQuoted(value.as_bytes())
                )));
            }
        }
        if self.signing_secret == self.serving_secret {
            return Err(Error::invalid(
                "signing and serving Secret must have different names",
            ));
        }
        Ok(())
    }

    pub fn host(&self) -> String {
        format!("{}.{}.svc", self.service, self.namespace)
    }

    pub(crate) fn metadata(&self, name: &str) -> ObjectMeta {
        let mut labels = BTreeMap::from([(
            "app.kubernetes.io/component".into(),
            "webhook-certificate".into(),
        )]);
        let annotations = (!self.release.is_empty()).then(|| {
            labels.insert("app.kubernetes.io/instance".into(), self.release.clone());
            BTreeMap::from([
                (RELEASE_NAME.into(), self.release.clone()),
                (RELEASE_NAMESPACE.into(), self.namespace.clone()),
            ])
        });
        ObjectMeta {
            name: Some(name.into()),
            namespace: Some(self.namespace.clone()),
            labels: Some(labels),
            annotations,
            ..Default::default()
        }
    }

    pub(crate) fn check_owner(&self, metadata: &ObjectMeta) -> Result<(), Error> {
        let get = |key| {
            metadata
                .annotations
                .as_ref()
                .and_then(|ann| ann.get(key))
                .map(String::as_str)
                .unwrap_or_default()
        };
        let release = get(RELEASE_NAME);
        let namespace = get(RELEASE_NAMESPACE);
        if self.release.is_empty() {
            if !release.is_empty() || !namespace.is_empty() {
                return Err(Error::invalid(
                    "object belongs to a Helm release; use the Helm certificate workflow",
                ));
            }
        } else if release != self.release || namespace != self.namespace {
            return Err(Error::invalid(format!(
                "object does not belong to Helm release {}/{}",
                self.namespace, self.release
            )));
        }
        Ok(())
    }
}

fn alnum(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

fn label(value: &str) -> bool {
    value.bytes().next().is_some_and(alnum)
        && value.bytes().last().is_some_and(alnum)
        && value.bytes().all(|b| alnum(b) || b == b'-')
}

fn namespace_error(value: &str) -> Option<&'static str> {
    if label(value) {
        None
    } else if value.split('.').all(label) {
        Some("must not contain dots")
    } else {
        Some(concat!(
            "a lowercase RFC 1123 label must consist of lower case alphanumeric characters or '-', and must start and end with an alphanumeric character",
            " (e.g. 'my-name',  or '123-abc', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?')"
        ))
    }
}

pub fn service_error(value: &str) -> Option<&'static str> {
    if label(value) && value.bytes().next().is_some_and(|b| b.is_ascii_lowercase()) {
        None
    } else {
        Some(concat!(
            "a DNS-1035 label must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character",
            " (e.g. 'my-name',  or 'abc-123', regex used for validation is '[a-z]([-a-z0-9]*[a-z0-9])?')"
        ))
    }
}

pub fn subdomain_error(value: &str) -> Option<&'static str> {
    if value.split('.').all(label) {
        None
    } else {
        Some(concat!(
            "a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '-' or '.', and must start and end with an alphanumeric character",
            " (e.g. 'example.com', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*')"
        ))
    }
}
