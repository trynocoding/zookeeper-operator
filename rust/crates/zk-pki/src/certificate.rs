use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};
use ensemble_config::GoQuoted;
use k8s_openapi::ByteString;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
};
use rustls::{
    CertificateError, RootCertStore,
    client::{WebPkiServerVerifier, danger::ServerCertVerifier},
    crypto::ring::sign::any_supported_type,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
    sign::CertifiedKey,
};
use time::{Duration, OffsetDateTime};
use x509_parser::{certificate::X509Certificate, extensions::GeneralName, parse_x509_certificate};

use crate::{Error, Options};

pub const CA_CERT: &str = "ca.crt";
pub const CA_KEY: &str = "ca.key";
pub const TLS_CERT: &str = "tls.crt";
pub const TLS_KEY: &str = "tls.key";
const CLOCK_SKEW: Duration = Duration::minutes(5);
const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const END: &str = "-----END CERTIFICATE-----";

pub type Material = BTreeMap<String, ByteString>;

pub(crate) fn data<'a>(material: Option<&'a Material>, name: &str) -> &'a [u8] {
    material
        .and_then(|fields| fields.get(name))
        .map(|value| &value.0[..])
        .unwrap_or_default()
}

pub fn new_root_material(options: &Options, now: OffsetDateTime) -> Result<Material, Error> {
    options.policy.validate()?;
    let root = new_ca(options, now)?;
    let ca = Authority::load(&root, now)?;
    let mut serving = ca.sign(options, data(Some(&root), CA_CERT), now)?;
    if let Some(key) = root.get(CA_KEY) {
        serving.insert(CA_KEY.into(), key.clone());
    }
    Ok(serving)
}

pub fn not_after(pem: &[u8]) -> Result<i64, Error> {
    let der = parse_one(pem)?;
    Ok(parse_certificate(&der)?.validity().not_after.timestamp())
}

pub(crate) fn new_ca(options: &Options, now: OffsetDateTime) -> Result<Material, Error> {
    let start = issuance_start(now);
    let mut name = DistinguishedName::new();
    name.push(
        DnType::CommonName,
        format!("ZooKeeper Operator webhook CA for {}", options.host()),
    );
    let mut params = CertificateParams::default();
    params.distinguished_name = name;
    params.not_before = start;
    params.not_after = start + options.policy.ca_lifetime();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params.serial_number = Some(serial_number()?.into());
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let cert = params.self_signed(&key)?;
    Ok(BTreeMap::from([
        (CA_CERT.into(), ByteString(cert.pem().into_bytes())),
        (CA_KEY.into(), ByteString(key.serialize_pem().into_bytes())),
    ]))
}

fn issuance_start(now: OffsetDateTime) -> OffsetDateTime {
    // The Go baseline writes whole-second GeneralizedTime after the 5-minute backdate.
    OffsetDateTime::from_unix_timestamp((now - CLOCK_SKEW).unix_timestamp())
        .expect("whole-second certificate timestamp")
}

fn serial_number() -> Result<Vec<u8>, Error> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|err| Error::invalid(format!("generate certificate serial: {err}")))?;
    if let Some(serial) = u128::from_be_bytes(bytes).checked_add(1) {
        Ok(serial.to_be_bytes().to_vec())
    } else {
        let mut serial = vec![0; 17];
        serial[0] = 1;
        Ok(serial)
    }
}

pub(crate) struct Authority {
    pub der: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
    not_before: OffsetDateTime,
    pub not_after: OffsetDateTime,
}

impl Authority {
    pub fn load(material: &Material, now: OffsetDateTime) -> Result<Self, Error> {
        let cert_pem = data(Some(material), CA_CERT);
        let key = checked_key(cert_pem, data(Some(material), CA_KEY))
            .map_err(|error| Error::invalid(format!("load signing key pair: {error}")))?;
        let der = parse_one(cert_pem)?;
        let cert = parse_certificate(&der)?;
        check_root(&cert, now)?;
        let key = KeyPair::try_from(key.secret_der())
            .map_err(|_| Error::invalid("expected an ECDSA P-256 signing key"))?;
        if key.algorithm() != &PKCS_ECDSA_P256_SHA256 {
            return Err(Error::invalid("expected an ECDSA P-256 signing key"));
        }
        let not_before = cert.validity().not_before.to_datetime();
        let not_after = cert.validity().not_after.to_datetime();
        Ok(Self {
            issuer: Issuer::from_ca_cert_der(&der, key)?,
            der,
            not_before,
            not_after,
        })
    }

    pub fn sign(
        &self,
        options: &Options,
        ca_pem: &[u8],
        now: OffsetDateTime,
    ) -> Result<Material, Error> {
        let start = issuance_start(now).max(self.not_before);
        let end = start + options.policy.serving_lifetime();
        if end > self.not_after {
            return Err(Error::invalid(format!(
                "signing CA expires too soon to issue a full {}-day serving certificate; rotate the CA or shorten the serving validity policy",
                options.policy.serving_days,
            )));
        }
        let host = options.host();
        let mut params = CertificateParams::new(vec![host.clone()])?;
        params.distinguished_name = DistinguishedName::new();
        params.not_before = start;
        params.not_after = end;
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.use_authority_key_identifier_extension = true;
        params.serial_number = Some(serial_number()?.into());
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
        let cert = params.signed_by(&key, &self.issuer)?;
        let material = BTreeMap::from([
            (CA_CERT.into(), ByteString(ca_pem.to_vec())),
            (TLS_CERT.into(), ByteString(cert.pem().into_bytes())),
            (TLS_KEY.into(), ByteString(key.serialize_pem().into_bytes())),
        ]);
        check_leaf(&material, &self.der, &host, now).map_err(|error| {
            Error::invalid(format!("validate newly signed certificate: {error}"))
        })?;
        Ok(material)
    }
}

pub(crate) fn root_certificate(
    pem: &[u8],
    now: OffsetDateTime,
) -> Result<CertificateDer<'static>, Error> {
    let der = parse_one(pem)?;
    check_root(&parse_certificate(&der)?, now)?;
    Ok(der)
}

fn check_root(cert: &X509Certificate<'_>, now: OffsetDateTime) -> Result<(), Error> {
    if !cert.is_ca()
        || !cert
            .key_usage()
            .ok()
            .flatten()
            .is_some_and(|usage| usage.value.key_cert_sign())
        || cert.issuer().as_raw() != cert.subject().as_raw()
        || cert.verify_signature(None).is_err()
    {
        return Err(Error::invalid("expected a self-signed signing CA"));
    }
    if now < cert.validity().not_before.to_datetime()
        || now >= cert.validity().not_after.to_datetime()
    {
        return Err(Error::invalid("signing CA is not currently valid"));
    }
    Ok(())
}

pub(crate) fn check_bundle(bundle: &[u8], expected: &CertificateDer<'_>) -> Result<(), Error> {
    let certs =
        parse_bundle(bundle).map_err(|error| Error::invalid(format!("parse caBundle: {error}")))?;
    if !certs.contains(expected) {
        return Err(Error::invalid(
            "caBundle does not contain the signing CA; refusing to change trust or serving credentials",
        ));
    }
    Ok(())
}

pub(crate) fn check_leaf(
    serving: &Material,
    ca: &CertificateDer<'_>,
    host: &str,
    now: OffsetDateTime,
) -> Result<OffsetDateTime, Error> {
    let public_ca = parse_one(data(Some(serving), CA_CERT))
        .map_err(|error| Error::invalid(format!("read serving Secret CA: {error}")))?;
    if public_ca != *ca {
        return Err(Error::invalid(
            "serving Secret CA does not match the signing CA",
        ));
    }
    let leaf_pem = data(Some(serving), TLS_CERT);
    checked_key(leaf_pem, data(Some(serving), TLS_KEY))
        .map_err(|error| Error::invalid(format!("load serving key pair: {error}")))?;
    let der = parse_one(leaf_pem)?;
    let cert = parse_certificate(&der)?;
    let parent = parse_certificate(ca)?;
    let not_before = cert.validity().not_before.to_datetime();
    let not_after = cert.validity().not_after.to_datetime();
    if cert.is_ca()
        || cert.validity().not_before < parent.validity().not_before
        || cert.validity().not_after > parent.validity().not_after
        || not_after <= not_before
    {
        return Err(Error::invalid(
            "serving certificate has invalid constraints or validity bounds",
        ));
    }
    if !cert
        .subject_alternative_name()
        .ok()
        .flatten()
        .is_some_and(|alt| {
            alt.value
                .general_names
                .iter()
                .any(|name| matches!(name, GeneralName::DNSName(dns) if *dns == host))
        })
    {
        return Err(Error::invalid(format!(
            "serving certificate does not contain the exact Service SAN {}",
            GoQuoted(host.as_bytes())
        )));
    }
    // An expired leaf may be renewed when its original chain and identity verify.
    let now = now.min(not_after);
    let mut roots = RootCertStore::empty();
    roots.add(ca.clone().into_owned()).map_err(|_| {
        Error::invalid("verify serving certificate: x509: certificate signed by unknown authority")
    })?;
    let verifier = WebPkiServerVerifier::builder(roots.into())
        .build()
        .map_err(|error| Error::invalid(format!("verify serving certificate: {error}")))?;
    let name = ServerName::try_from(host)
        .map_err(|error| Error::invalid(format!("verify serving certificate: {error}")))?;
    let timestamp = u64::try_from(now.unix_timestamp())
        .map_err(|_| Error::invalid("verify serving certificate: time precedes Unix epoch"))?;
    verifier
        .verify_server_cert(
            &der,
            &[],
            &name,
            &[],
            UnixTime::since_unix_epoch(std::time::Duration::from_secs(timestamp)),
        )
        .map_err(|error| {
            Error::invalid(format!(
                "verify serving certificate: {}",
                verify_message(error, now, not_before, not_after)
            ))
        })?;
    Ok(not_after)
}

fn verify_message(
    error: rustls::Error,
    now: OffsetDateTime,
    not_before: OffsetDateTime,
    not_after: OffsetDateTime,
) -> String {
    match error {
        rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer | CertificateError::BadSignature,
        ) => "x509: certificate signed by unknown authority".into(),
        rustls::Error::InvalidCertificate(
            CertificateError::InvalidPurpose | CertificateError::InvalidPurposeContext { .. },
        ) => "x509: certificate specifies an incompatible key usage".into(),
        rustls::Error::InvalidCertificate(
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. },
        ) => format!(
            "x509: certificate has expired or is not yet valid: current time {} is before {}",
            timestamp(now),
            timestamp(not_before)
        ),
        rustls::Error::InvalidCertificate(
            CertificateError::Expired | CertificateError::ExpiredContext { .. },
        ) => format!(
            "x509: certificate has expired or is not yet valid: current time {} is after {}",
            timestamp(now),
            timestamp(not_after)
        ),
        error => error.to_string(),
    }
}

fn timestamp(time: OffsetDateTime) -> String {
    time.format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| time.to_string())
}

fn checked_key(cert_pem: &[u8], key_pem: &[u8]) -> Result<PrivateKeyDer<'static>, Error> {
    let cert = rustls_pemfile::certs(&mut &cert_pem[..])
        .next()
        .transpose()
        .map_err(|_| Error::invalid("tls: failed to find any PEM data in certificate input"))?
        .ok_or_else(|| Error::invalid("tls: failed to find any PEM data in certificate input"))?;
    let key = rustls_pemfile::private_key(&mut &key_pem[..])
        .map_err(|_| Error::invalid("tls: failed to parse private key"))?
        .ok_or_else(|| Error::invalid("tls: failed to find any PEM data in key input"))?;
    parse_certificate(&cert)?;
    let signing_key =
        any_supported_type(&key).map_err(|_| Error::invalid("tls: failed to parse private key"))?;
    CertifiedKey::new(vec![cert], signing_key)
        .keys_match()
        .map_err(|_| Error::invalid("tls: private key does not match public key"))?;
    Ok(key)
}

fn parse_certificate(der: &[u8]) -> Result<X509Certificate<'_>, Error> {
    match parse_x509_certificate(der) {
        Ok(([], cert)) => Ok(cert),
        Ok(_) => Err(Error::invalid("x509: trailing data")),
        Err(_) => Err(Error::invalid("x509: malformed certificate")),
    }
}

fn parse_one(pem: &[u8]) -> Result<CertificateDer<'static>, Error> {
    let mut certs = parse_bundle(pem)?;
    if certs.len() != 1 {
        return Err(Error::invalid("expected exactly one certificate"));
    }
    Ok(certs.remove(0))
}

fn parse_bundle(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, Error> {
    let pem = String::from_utf8_lossy(pem);
    let mut rest = pem.trim();
    let mut certs = Vec::new();
    while !rest.is_empty() {
        let body = rest
            .strip_prefix(BEGIN)
            .ok_or_else(|| Error::invalid("expected a PEM certificate"))?;
        let (body, tail) = body
            .split_once(END)
            .filter(|(body, _)| !body.contains("-----BEGIN"))
            .ok_or_else(|| Error::invalid("invalid PEM certificate boundary"))?;
        let opening_line = body
            .split_once('\n')
            .filter(|(line, body)| line.trim_ascii_end().is_empty() && body.ends_with('\n'))
            .ok_or_else(|| Error::invalid("invalid PEM certificate"))?;
        let encoded: Vec<_> = opening_line
            .1
            .bytes()
            .filter(|byte| !matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
            .collect();
        let der = STANDARD
            .decode(encoded)
            .map_err(|_| Error::invalid("invalid PEM certificate"))?;
        parse_certificate(&der)?;
        certs.push(der.into());
        rest = tail.trim();
    }
    Ok(certs)
}
