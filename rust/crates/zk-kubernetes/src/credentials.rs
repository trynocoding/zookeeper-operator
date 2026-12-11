use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use k8s_openapi::{
    ByteString,
    api::{apps::v1::StatefulSet, core::v1::Secret},
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};
use kube::{Api, api::PostParams};
use sha2::{Digest, Sha256};
use zk_api::ZookeeperCluster;
use zk_build::{
    JAAS_ADMIN_HASH_ANNOTATION, JAAS_ADMIN_USER, JAAS_CONFIG_KEY, JAAS_USERS_SECRET_TYPE,
    common_labels, render_server_jaas, short_hash,
};
use zk_controller::{ZOOKEEPER_CONTAINER_NAME, owned_object, template_annotation};
use zk_ensemble::super_user_digest;

use crate::{Error, Kubernetes, controller_ref, name, namespace, uid};

pub struct OperatorCredential {
    pub username: Vec<u8>,
    pub password: Vec<u8>,
}

impl OperatorCredential {
    pub fn hash(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(&self.username);
        hash.update([0]);
        hash.update(&self.password);
        hex::encode(hash.finalize())
    }

    pub fn digest(&self) -> Vec<u8> {
        super_user_digest(&self.username, &self.password)
    }
}

impl Kubernetes {
    pub async fn ensure_credential(
        &self,
        cluster: &ZookeeperCluster,
    ) -> Result<OperatorCredential, Error> {
        let ns = namespace(&cluster.metadata)?;
        let cluster_name = name(&cluster.metadata)?;
        let secret_name = format!("{cluster_name}-superuser");
        let secrets = self.namespaced::<Secret>(ns);
        let live_secret = secrets.get_opt(&secret_name).await?;
        let running = self
            .namespaced::<StatefulSet>(ns)
            .get_opt(cluster_name)
            .await?;
        if let Some(set) = &running
            && !owned_object(&set.metadata, cluster)
        {
            return Err(Error::Policy(format!(
                "StatefulSet {cluster_name} is not controlled by {cluster_name}"
            )));
        }
        let requires_sasl = cluster.spec.client_auth.is_some();
        if let Some(secret) = live_secret {
            if !owned_object(&secret.metadata, cluster)
                || secret.metadata.deletion_timestamp.is_some()
            {
                return Err(Error::Policy(format!(
                    "secret {secret_name} is not available or not controlled by {cluster_name}"
                )));
            }
            let mut data = secret.data.unwrap_or_default();
            let username = data.remove("username").unwrap_or_default().0;
            let password = data.remove("password").unwrap_or_default().0;
            if username.is_empty() || password.is_empty() {
                return Err(Error::Policy(format!(
                    "secret {secret_name} must contain \"username\" and \"password\""
                )));
            }
            let credential = OperatorCredential { username, password };
            if requires_sasl {
                if credential.username != JAAS_ADMIN_USER.as_bytes()
                    || secret.immutable != Some(true)
                {
                    return Err(Error::Policy(format!(
                        "secret {secret_name} must be the immutable operator SASL credential"
                    )));
                }
                if let Some(set) = &running
                    && template_annotation(set, JAAS_ADMIN_HASH_ANNOTATION) != credential.hash()
                {
                    return Err(Error::Policy(format!(
                        "secret {secret_name} differs from the SASL credential pinned by the StatefulSet"
                    )));
                }
            } else if let Some(set) = &running
                && !template_uses_digest(set, &credential.digest())
            {
                return Err(Error::Policy(format!(
                    "secret {secret_name} differs from the running credential; restore the original Secret"
                )));
            }
            return Ok(credential);
        }
        if running.is_some() || cluster.status.recovery_replicas != 0 {
            return Err(Error::Policy(format!(
                "secret {secret_name} is missing; restore the original credential from backup"
            )));
        }
        let mut random = [0u8; 24];
        getrandom::fill(&mut random)
            .map_err(|err| Error::Policy(format!("generating operator credential: {err}")))?;
        let credential = OperatorCredential {
            username: JAAS_ADMIN_USER.as_bytes().to_vec(),
            password: URL_SAFE_NO_PAD.encode(random).into_bytes(),
        };
        let secret = Secret {
            metadata: managed_metadata(cluster, secret_name.clone())?,
            type_: Some("Opaque".into()),
            data: Some(
                [
                    ("username".into(), ByteString(credential.username.clone())),
                    ("password".into(), ByteString(credential.password.clone())),
                ]
                .into(),
            ),
            immutable: requires_sasl.then_some(true),
            ..Default::default()
        };
        create_secret(&secrets, &secret, "operator credential", ns, &secret_name).await?;
        Ok(credential)
    }

    pub async fn ensure_server_jaas(
        &self,
        cluster: &ZookeeperCluster,
        admin: &OperatorCredential,
    ) -> Result<Option<String>, Error> {
        let Some(auth) = &cluster.spec.client_auth else {
            return Ok(None);
        };
        let ns = namespace(&cluster.metadata)?;
        let users_name = &auth.users_secret_name;
        let api = self.namespaced::<Secret>(ns);
        let users = api.get(users_name).await.map_err(|err| {
            Error::Policy(format!(
                "reading SASL accounts Secret {ns}/{users_name}: {err}"
            ))
        })?;
        if users.type_.as_deref() != Some(JAAS_USERS_SECRET_TYPE)
            || users.immutable != Some(true)
            || users.metadata.deletion_timestamp.is_some()
        {
            return Err(Error::Policy(format!(
                "SASL accounts Secret {ns}/{users_name} must be an immutable {JAAS_USERS_SECRET_TYPE} Secret"
            )));
        }
        let jaas = render_server_jaas(&users.data.unwrap_or_default(), &admin.password).map_err(
            |err| {
                Error::Policy(format!(
                    "invalid SASL accounts Secret {ns}/{users_name}: {err}"
                ))
            },
        )?;
        let cluster_name = name(&cluster.metadata)?;
        let cluster_uid = uid(&cluster.metadata)?;
        let user_uid = uid(&users.metadata)?;
        let id = short_hash(format!("{cluster_uid}\0{user_uid}\0{}\0v1", admin.hash()).as_bytes());
        let secret_name = format!("{cluster_name}.jaas-{id}");
        let current = api.get_opt(&secret_name).await.map_err(|err| {
            Error::Policy(format!(
                "reading managed JAAS Secret {ns}/{secret_name}: {err}"
            ))
        })?;
        if let Some(current) = current {
            if !owned_object(&current.metadata, cluster)
                || current.immutable != Some(true)
                || current.metadata.deletion_timestamp.is_some()
                || current
                    .data
                    .as_ref()
                    .and_then(|data| data.get(JAAS_CONFIG_KEY))
                    .is_none_or(|data| data.0 != jaas.as_bytes())
            {
                return Err(Error::Policy(format!(
                    "managed JAAS Secret {ns}/{secret_name} does not match this cluster revision"
                )));
            }
            return Ok(Some(secret_name));
        }
        let secret = Secret {
            metadata: managed_metadata(cluster, secret_name.clone())?,
            data: Some([(JAAS_CONFIG_KEY.into(), ByteString(jaas.into_bytes()))].into()),
            type_: Some("Opaque".into()),
            immutable: Some(true),
            ..Default::default()
        };
        create_secret(&api, &secret, "managed JAAS", ns, &secret_name).await?;
        Ok(Some(secret_name))
    }
}

fn managed_metadata(cluster: &ZookeeperCluster, name: String) -> Result<ObjectMeta, Error> {
    Ok(ObjectMeta {
        name: Some(name),
        namespace: Some(namespace(&cluster.metadata)?.into()),
        labels: Some(common_labels(cluster)),
        owner_references: Some(vec![controller_ref(cluster)?]),
        ..Default::default()
    })
}

async fn create_secret(
    api: &Api<Secret>,
    secret: &Secret,
    kind: &str,
    ns: &str,
    name: &str,
) -> Result<(), Error> {
    api.create(&PostParams::default(), secret)
        .await
        .map_err(|err| {
            // Admission responses may contain the Secret data. Only return the API reason.
            let reason = match &err {
                kube::Error::Api(response) => response.reason.as_str(),
                _ => "Unknown",
            };
            Error::Policy(format!("creating {kind} Secret {ns}/{name}: {reason}"))
        })?;
    Ok(())
}

fn template_uses_digest(set: &StatefulSet, digest: &[u8]) -> bool {
    let at = set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref());
    let containers = at
        .map(|spec| spec.containers.as_slice())
        .unwrap_or_default();
    let mut found = false;
    let flags = containers
        .iter()
        .filter(|container| container.name == ZOOKEEPER_CONTAINER_NAME)
        .flat_map(|container| container.env.as_deref().unwrap_or_default())
        .filter(|env| env.name == "SERVER_JVMFLAGS")
        .filter_map(|env| env.value.as_deref())
        .flat_map(str::split_whitespace);
    for flag in flags {
        if let Some(value) =
            flag.strip_prefix("-Dzookeeper.DigestAuthenticationProvider.superDigest=")
        {
            if value.as_bytes() != digest {
                return false;
            }
            found = true;
        }
    }
    found
}
