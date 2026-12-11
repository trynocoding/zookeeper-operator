use std::{path::Path, time::Duration};

use ensemble_config::GoQuoted;
use k8s_openapi::api::{
    admissionregistration::v1::ValidatingWebhookConfiguration, core::v1::Secret,
};
use kube::{
    Api, Client,
    api::{Patch, PatchParams, PostParams},
};
use serde_json::json;
use time::{Duration as CalendarDuration, OffsetDateTime};

use crate::{
    Error, Options,
    certificate::{
        Authority, CA_CERT, TLS_CERT, TLS_KEY, check_bundle, check_leaf, data, new_ca,
        root_certificate,
    },
};

pub struct Certificates<'a> {
    secrets: Api<Secret>,
    webhooks: Api<ValidatingWebhookConfiguration>,
    options: &'a Options,
}

impl<'a> Certificates<'a> {
    pub fn new(client: Client, options: &'a Options) -> Self {
        Self {
            secrets: Api::namespaced(client.clone(), &options.namespace),
            webhooks: Api::all(client),
            options,
        }
    }

    pub async fn ensure(&self, now: OffsetDateTime, renew: bool) -> Result<(), Error> {
        self.options.policy.validate()?;
        // client-go's DefaultRetry is 5 attempts, 10 ms plus up to 10% positive jitter.
        for _ in 0..4 {
            match self.ensure_once(now, renew).await {
                Err(error) if error.is_write_conflict() => {
                    let mut rand = [0; 2];
                    let _ = getrandom::fill(&mut rand);
                    let jitter = u64::from(u16::from_le_bytes(rand)) % 1000;
                    tokio::time::sleep(Duration::from_micros(10_000 + jitter)).await;
                }
                result => return result,
            }
        }
        self.ensure_once(now, renew).await
    }

    async fn ensure_once(&self, now: OffsetDateTime, renew: bool) -> Result<(), Error> {
        let o = self.options;
        let configuration = self.lookup().await?;
        let trust = configuration
            .as_ref()
            .map_or(&[][..], |(config, index)| ca_bundle(config, *index));
        if renew && trust.is_empty() {
            return Err(Error::invalid(
                "webhook caBundle is missing; run CA injection before renewing",
            ));
        }
        let signer = self.get_secret(&o.signing_secret).await?;
        let serving = self.get_secret(&o.serving_secret).await?;
        if renew && (signer.is_none() || serving.is_none()) {
            return Err(Error::invalid(
                "renewal requires both the signing and serving Secrets; recover the missing Secret first",
            ));
        }
        let signer = match signer {
            Some(signer) => signer,
            None if configuration.is_some() || serving.is_some() => {
                return Err(Error::invalid(
                    "signing CA is missing for an existing installation; restore it instead of generating a new CA",
                ));
            }
            None => {
                self.secrets
                    .create(
                        &PostParams::default(),
                        &Secret {
                            metadata: o.metadata(&o.signing_secret),
                            data: Some(new_ca(o, now)?),
                            ..Default::default()
                        },
                    )
                    .await?
            }
        };
        let signer_data = signer.data.unwrap_or_default();
        let ca = Authority::load(&signer_data, now)?;
        if !trust.is_empty() {
            check_bundle(trust, &ca.der)?;
        }
        if ca.not_after - now <= CalendarDuration::days(o.policy.serving_days + 365) {
            eprintln!(
                "{} WARN webhook CA approaching renewal limit; plan root rotation notAfter={} servingValidityDays={}",
                log_time(),
                log_certificate_time(ca.not_after),
                o.policy.serving_days
            );
        }
        if let Some(secret) = &serving {
            let empty = Default::default();
            let expiry = check_leaf(
                secret.data.as_ref().unwrap_or(&empty),
                &ca.der,
                &o.host(),
                now,
            )?;
            let remaining = expiry - now;
            let due = if renew {
                o.force || remaining <= CalendarDuration::days(o.policy.renew_before_days)
            } else {
                remaining <= CalendarDuration::ZERO
            };
            if !due {
                eprintln!(
                    "{} INFO reusing webhook certificate leafNotAfter={} caNotAfter={}",
                    log_time(),
                    log_certificate_time(expiry),
                    log_certificate_time(ca.not_after)
                );
                return Ok(());
            }
        }

        let mut replacement = ca.sign(o, data(Some(&signer_data), CA_CERT), now)?;
        if let Some(mut secret) = serving {
            // Both halves of the pair are updated in the same resourceVersion-guarded PUT.
            let existing = secret.data.get_or_insert_default();
            for field in [TLS_CERT, TLS_KEY] {
                if let Some(value) = replacement.remove(field) {
                    existing.insert(field.into(), value);
                }
            }
            self.secrets
                .replace(&o.serving_secret, &PostParams::default(), &secret)
                .await?;
        } else {
            self.secrets
                .create(
                    &PostParams::default(),
                    &Secret {
                        metadata: o.metadata(&o.serving_secret),
                        data: Some(replacement),
                        type_: Some("kubernetes.io/tls".into()),
                        ..Default::default()
                    },
                )
                .await?;
        }
        eprintln!(
            "{} INFO webhook serving certificate issued under the existing CA service={}",
            log_time(),
            o.host()
        );
        Ok(())
    }

    pub async fn inject(&self, now: OffsetDateTime) -> Result<(), Error> {
        let o = self.options;
        let (config, index) = self
            .lookup()
            .await?
            .ok_or_else(|| Error::invalid("webhook configuration is missing"))?;
        let serving;
        let file_data;
        let ca_pem = if let Some(path) = &o.ca_file {
            file_data = std::fs::read(path).map_err(|err| file_error("open", path, &err))?;
            &file_data
        } else {
            serving = self
                .get_secret(&o.serving_secret)
                .await?
                .ok_or_else(|| Error::invalid("serving Secret is missing"))?;
            data(serving.data.as_ref(), CA_CERT)
        };
        let ca = root_certificate(ca_pem, now)?;
        let trust = ca_bundle(&config, index);
        if !trust.is_empty() {
            return check_bundle(trust, &ca);
        }
        let version = config
            .metadata
            .resource_version
            .as_deref()
            .unwrap_or_default();
        let patch = serde_json::from_value(json!([
            {"op":"test","path":"/metadata/resourceVersion","value":version},
            {"op":"add","path": format!("/webhooks/{index}/clientConfig/caBundle"),"value": k8s_openapi::ByteString(ca_pem.to_vec())}
        ]))?;
        self.webhooks
            .patch(
                &o.configuration,
                &PatchParams::default(),
                &Patch::<()>::Json(patch),
            )
            .await?;
        eprintln!(
            "{} INFO webhook CA injected configuration={}",
            log_time(),
            o.configuration
        );
        Ok(())
    }

    async fn lookup(&self) -> Result<Option<(ValidatingWebhookConfiguration, usize)>, Error> {
        let o = self.options;
        let Some(config) = self.webhooks.get_opt(&o.configuration).await? else {
            return Ok(None);
        };
        o.check_owner(&config.metadata).map_err(|error| {
            Error::invalid(format!(
                "webhook configuration {}: {error}",
                o.configuration
            ))
        })?;
        let webhook = GoQuoted(o.webhook.as_bytes());
        let (index, entry) = config
            .webhooks
            .as_deref()
            .unwrap_or_default()
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.name == o.webhook)
            .ok_or_else(|| {
                Error::invalid(format!(
                    "webhook {webhook} not found in {}",
                    o.configuration
                ))
            })?;
        if !entry
            .client_config
            .service
            .as_ref()
            .is_some_and(|svc| svc.name == o.service && svc.namespace == o.namespace)
        {
            return Err(Error::invalid(format!(
                "webhook {webhook} does not target {}; Service identity is immutable",
                o.host()
            )));
        }
        Ok(Some((config, index)))
    }

    async fn get_secret(&self, name: &str) -> Result<Option<Secret>, Error> {
        let Some(secret) = self.secrets.get_opt(name).await? else {
            return Ok(None);
        };
        self.options
            .check_owner(&secret.metadata)
            .map_err(|error| {
                Error::invalid(format!("Secret {}/{name}: {error}", self.options.namespace))
            })?;
        Ok(Some(secret))
    }
}

fn ca_bundle(config: &ValidatingWebhookConfiguration, index: usize) -> &[u8] {
    config.webhooks.as_deref().unwrap_or_default()[index]
        .client_config
        .ca_bundle
        .as_ref()
        .map(|bundle| bundle.0.as_slice())
        .unwrap_or_default()
}

fn log_time() -> String {
    let now = OffsetDateTime::now_utc();
    // slog uses the process timezone for its prefix.
    let local = time::UtcOffset::current_local_offset().map_or(now, |offset| now.to_offset(offset));
    format!(
        "{:04}/{:02}/{:02} {:02}:{:02}:{:02}",
        local.year(),
        u8::from(local.month()),
        local.day(),
        local.hour(),
        local.minute(),
        local.second()
    )
}

fn log_certificate_time(date: OffsetDateTime) -> String {
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z",
        date.year(),
        u8::from(date.month()),
        date.day(),
        date.hour(),
        date.minute(),
        date.second()
    )
}

pub fn file_error(action: &str, path: &Path, error: &std::io::Error) -> Error {
    let reason = match error.kind() {
        std::io::ErrorKind::NotFound => "no such file or directory".into(),
        std::io::ErrorKind::AlreadyExists => "file exists".into(),
        std::io::ErrorKind::PermissionDenied => "permission denied".into(),
        std::io::ErrorKind::IsADirectory => "is a directory".into(),
        std::io::ErrorKind::NotADirectory => "not a directory".into(),
        _ => error.to_string(),
    };
    Error::invalid(format!("{action} {}: {reason}", path.display()))
}
