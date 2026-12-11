use k8s_openapi::api::{apps::v1::StatefulSet, core::v1::Secret};
use rustls::{
    RootCertStore, SignatureAlgorithm,
    client::WebPkiServerVerifier,
    crypto::ring::sign::any_supported_type,
    pki_types::{ServerName, UnixTime},
    sign::CertifiedKey,
};
use sha2::{Digest, Sha256};
use std::{str, sync::Arc};
use x509_parser::parse_x509_certificate;
use zk_api::ZookeeperCluster;
use zk_build::client_hostname;
use zk_controller::template_annotation;
use zk_kubernetes::Kubernetes;

use crate::reconcile::Error;

pub(crate) struct ClientTls {
    pub ca_hash: String,
    pub ca_pem: String,
    pub server_name: String,
}

pub(crate) fn key_pair(
    mut cert_pem: &[u8],
    mut key_pem: &[u8],
) -> Result<CertifiedKey, std::io::Error> {
    let certs = rustls_pemfile::certs(&mut cert_pem).collect::<Result<Vec<_>, _>>()?;
    let private = rustls_pemfile::private_key(&mut key_pem)?
        .ok_or_else(|| std::io::Error::other("no private key"))?;
    let key = any_supported_type(&private).map_err(std::io::Error::other)?;
    let certified = CertifiedKey::new(certs, key);
    certified.keys_match().map_err(std::io::Error::other)?;
    Ok(certified)
}

pub(crate) async fn client_tls(
    kube: &Kubernetes,
    cluster: &ZookeeperCluster,
    running: Option<&StatefulSet>,
    domain: &str,
) -> Result<Option<ClientTls>, Error> {
    let Some(tls) = &cluster.spec.client_tls else {
        return Ok(None);
    };
    let ns = cluster.metadata.namespace.as_deref().unwrap_or_default();
    let key = format!("{ns}/{}", tls.secret_name);
    let secret = kube
        .namespaced::<Secret>(ns)
        .get(&tls.secret_name)
        .await
        .map_err(|error| {
            Error::Policy(format!(
                "reading client TLS Secret {key}: {}",
                super::reconcile::api_message(&error)
            ))
        })?;
    let context = format!("client TLS Secret {key}");
    let fault = |message: &str| Error::Policy(format!("{context} {message}"));
    if secret.type_.as_deref() != Some("kubernetes.io/tls")
        || secret.immutable != Some(true)
        || secret.metadata.deletion_timestamp.is_some()
    {
        return Err(fault("must be an immutable kubernetes.io/tls Secret"));
    }
    let data = secret.data.unwrap_or_default();
    let read = |field: &str| {
        data.get(field)
            .map(|data| data.0.as_slice())
            .unwrap_or_default()
    };
    let ca = read("ca.crt");
    let ca_hash = hex::encode(Sha256::digest(ca));
    if running.is_some_and(|set| {
        template_annotation(set, "zookeeper.operator.io/client-tls-ca-hash") != ca_hash
    }) {
        return Err(fault("must preserve the running revision's ca.crt bundle"));
    }
    let ca_pem = str::from_utf8(ca).map_err(|_| fault("must contain a PEM CA bundle in ca.crt"))?;
    let mut ca_reader = ca;
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(rustls_pemfile::certs(&mut ca_reader).filter_map(Result::ok));
    if roots.is_empty() {
        return Err(fault("must contain a PEM CA bundle in ca.crt"));
    }
    let certified = key_pair(read("tls.crt"), read("tls.key"))
        .map_err(|_| fault("does not contain a valid tls.crt/tls.key pair"))?;
    let algorithm = certified.key.algorithm();
    if !matches!(
        algorithm,
        SignatureAlgorithm::RSA | SignatureAlgorithm::ECDSA
    ) {
        let algorithm = if algorithm == SignatureAlgorithm::ED25519 {
            "Ed25519".to_owned()
        } else {
            format!("{algorithm:?}")
        };
        return Err(fault(&format!(
            "uses unsupported key algorithm {algorithm}; ZooKeeper supports RSA and ECDSA"
        )));
    }
    let (leaf, chain) = certified
        .cert
        .split_first()
        .ok_or_else(|| fault("contains a malformed leaf certificate"))?;
    parse_x509_certificate(leaf.as_ref())
        .map_err(|_| fault("contains a malformed leaf certificate"))?;
    for intermediate in chain {
        parse_x509_certificate(intermediate.as_ref())
            .map_err(|_| fault("contains a malformed certificate chain"))?;
    }
    let server_name = client_hostname(cluster, domain);
    let verify_error = |error: &dyn std::fmt::Display| {
        Error::Policy(format!(
            "verifying client TLS Secret {key} for {server_name}: {error}"
        ))
    };
    let identity =
        ServerName::try_from(server_name.as_str()).map_err(|error| verify_error(&error))?;
    let verifier = WebPkiServerVerifier::builder(Arc::new(roots))
        .build()
        .map_err(|error| verify_error(&error))?;
    rustls::client::danger::ServerCertVerifier::verify_server_cert(
        verifier.as_ref(),
        leaf,
        chain,
        &identity,
        &[],
        UnixTime::now(),
    )
    .map_err(|error| verify_error(&error))?;
    Ok(Some(ClientTls {
        ca_hash,
        ca_pem: ca_pem.into(),
        server_name,
    }))
}
