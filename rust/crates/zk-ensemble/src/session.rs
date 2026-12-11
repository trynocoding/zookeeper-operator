use std::{future::Future, net::SocketAddr, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use ensemble_config::{Config, Member, ParseError, parse_config};
use rustls::pki_types::ServerName;
use sha1::{Digest, Sha1};
use tokio::time::timeout;
use zk_controller::config_version;
use zookeeper_client::{
    Acls, CreateMode, EnsembleUpdate, Error as ZooKeeperError, SaslOptions, TlsOptions,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const CHECKPOINT_PATH: &str = "/.zookeeper-operator-membership";

#[derive(Clone, Copy)]
pub enum Auth<'a> {
    Digest {
        username: &'a [u8],
        password: &'a [u8],
    },
    Sasl {
        username: &'a str,
        password: &'a str,
    },
}

pub struct Tls<'a> {
    pub ca_pem: &'a str,
    /// Client Service identity, independent of the Pod IPs used for dialing.
    pub server_name: &'a str,
}

pub struct Client {
    session: zookeeper_client::Client,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("zookeeper ensemble is unavailable{0}")]
    Unavailable(String),
    #[error("context deadline exceeded")]
    DeadlineExceeded,
    #[error("zookeeper configuration version conflict: {0}")]
    Conflict(String),
    #[error("missing ZooKeeper SASL credentials")]
    MissingSaslCredentials,
    #[error("invalid ZooKeeper TLS server name")]
    ServerName,
    #[error("invalid ZooKeeper TLS options: {0}")]
    TlsOptions(#[source] ZooKeeperError),
    #[error("invalid UTF-8 in the member server line")]
    InvalidServerLine,
    #[error("zookeeper authentication failed: {0}")]
    Authentication(String),
    #[error(transparent)]
    Config(#[from] ParseError),
    #[error("{message}")]
    Request {
        message: String,
        #[source]
        source: ZooKeeperError,
    },
}

impl Error {
    pub fn needs_reobservation(&self) -> bool {
        matches!(self, Self::Conflict(_) | Self::DeadlineExceeded)
    }
}

impl Client {
    pub async fn dial(
        endpoints: &[SocketAddr],
        auth: Auth<'_>,
        tls: Option<Tls<'_>>,
    ) -> Result<Self, Error> {
        if let Auth::Sasl { username, password } = auth
            && (username.is_empty() || password.is_empty())
        {
            return Err(Error::MissingSaslCredentials);
        }
        if endpoints.is_empty() {
            return Err(Error::Unavailable(String::new()));
        }
        let endpoints = endpoints
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let mut connector =
            zookeeper_client::Client::connector().with_session_timeout(REQUEST_TIMEOUT);
        if let Auth::Sasl { username, password } = auth {
            connector = connector.with_sasl(SaslOptions::digest_md5(
                username.to_owned(),
                password.to_owned(),
            ));
        }
        let dial = async {
            if let Some(tls) = tls {
                let server_name = ServerName::try_from(tls.server_name)
                    .map_err(|_| Error::ServerName)?
                    .to_owned();
                let options = TlsOptions::new()
                    .with_pem_ca(tls.ca_pem)
                    .map_err(Error::TlsOptions)?
                    .with_server_name(server_name);
                connector
                    .with_tls(options)
                    .secure_connect(&endpoints.join(","))
                    .await
            } else {
                connector.connect(&endpoints.join(",")).await
            }
            .map_err(|error| {
                if error == ZooKeeperError::Timeout {
                    dial_timeout(&endpoints)
                } else {
                    Error::Unavailable(format!(": {}", go_message(&error)))
                }
            })
        };
        let session = timeout(REQUEST_TIMEOUT, dial)
            .await
            .map_err(|_| dial_timeout(&endpoints))??;
        if let Auth::Digest { username, password } = auth {
            let credential = [username, b":", password].concat();
            session
                .auth("digest", &credential)
                .await
                .map_err(|error| Error::Authentication(go_message(&error)))?;
        }
        Ok(Self { session })
    }

    pub async fn config(&self) -> Result<Config, Error> {
        let (data, _) = run_request(self.session.get_config()).await?;
        Ok(parse_config(&data)?)
    }

    pub async fn add_member(&self, member: &Member, version: i64) -> Result<(), Error> {
        let line = String::from_utf8(member.server_line()).map_err(|_| Error::InvalidServerLine)?;
        self.reconfigure(Some(line.as_str()), None, version).await
    }

    pub async fn remove_member(&self, id: i32, version: i64) -> Result<(), Error> {
        let id = id.to_string();
        self.reconfigure(None, Some(id.as_str()), version).await
    }

    async fn reconfigure(
        &self,
        joining: Option<&str>,
        leaving: Option<&str>,
        version: i64,
    ) -> Result<(), Error> {
        let update = EnsembleUpdate::Incremental {
            joinings: joining.into_iter(),
            leavings: leaving.into_iter(),
        };
        match run_request(self.session.update_ensemble(update, Some(version))).await {
            Ok(_) => Ok(()),
            Err(Error::Request {
                source: ZooKeeperError::BadVersion,
                message,
            }) => Err(Error::Conflict(message)),
            Err(error) => Err(error),
        }
    }

    /// Write through the quorum and reread the config within one deadline.
    pub async fn confirm_config(&self, version: i64) -> Result<(), Error> {
        let data = config_version(version);
        timeout(REQUEST_TIMEOUT, async {
            match self
                .session
                .create(
                    CHECKPOINT_PATH,
                    data.as_bytes(),
                    &CreateMode::Persistent.with_acls(Acls::creator_all()),
                )
                .await
            {
                Ok(_) => {}
                Err(ZooKeeperError::NodeExists) => {
                    self.session
                        .set_data(CHECKPOINT_PATH, data.as_bytes(), None)
                        .await
                        .map_err(request_error)?;
                }
                Err(error) => return Err(request_error(error)),
            }
            let observed = self.config().await?;
            if observed.version == version {
                Ok(())
            } else {
                Err(Error::Conflict(format!(
                    "confirmed version {data}, observed {}",
                    config_version(observed.version)
                )))
            }
        })
        .await
        .map_err(|_| Error::DeadlineExceeded)?
    }

    /// Dropping the last client handle asks the session task to close its session.
    pub fn close(self) {
        drop(self);
    }
}

pub fn super_user_digest(username: &[u8], password: &[u8]) -> Vec<u8> {
    let mut digest = Sha1::new();
    digest.update(username);
    digest.update(b":");
    digest.update(password);
    [
        username,
        b":",
        STANDARD.encode(digest.finalize()).as_bytes(),
    ]
    .concat()
}

async fn run_request<T>(
    request: impl Future<Output = Result<T, ZooKeeperError>>,
) -> Result<T, Error> {
    timeout(REQUEST_TIMEOUT, request)
        .await
        .map_err(|_| Error::DeadlineExceeded)?
        .map_err(request_error)
}

fn dial_timeout(endpoints: &[String]) -> Error {
    Error::Unavailable(format!(
        ": timed out connecting to [{}]",
        endpoints.join(" ")
    ))
}

fn request_error(source: ZooKeeperError) -> Error {
    Error::Request {
        message: go_message(&source),
        source,
    }
}

fn go_message(error: &ZooKeeperError) -> String {
    match error {
        ZooKeeperError::BadVersion => "zk: version conflict".into(),
        ZooKeeperError::NoAuth => "zk: not authenticated".into(),
        ZooKeeperError::NoNode => "zk: node does not exist".into(),
        ZooKeeperError::NodeExists => "zk: node already exists".into(),
        ZooKeeperError::InvalidAcl => "zk: invalid ACL specified".into(),
        ZooKeeperError::AuthFailed => "zk: client authentication failed".into(),
        ZooKeeperError::SessionExpired => "zk: session has been expired by the server".into(),
        ZooKeeperError::ClientClosed | ZooKeeperError::ConnectionLoss => "zk: connection closed".into(),
        ZooKeeperError::ReconfigDisabled => "attempts to perform a reconfiguration operation when reconfiguration feature is disabled".into(),
        _ => error.to_string(),
    }
}
