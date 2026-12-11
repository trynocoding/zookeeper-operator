use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use ensemble_config::GoQuoted;
use k8s_openapi::api::core::v1::Pod;
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use zk_controller::{RuntimeMember, pod_admin_port, pod_id, pod_name};

const ADMIN_TIMEOUT: Duration = Duration::from_secs(3);
const READ_LIMIT: usize = 1 << 20;

#[derive(Debug, Clone)]
pub struct PodRef {
    pub id: i32,
    pub name: String,
    pub ip: Option<IpAddr>,
    pub admin_port: Option<i32>,
}

impl From<&Pod> for PodRef {
    fn from(pod: &Pod) -> Self {
        Self {
            id: pod_id(pod_name(pod)),
            name: pod_name(pod).into(),
            ip: pod
                .status
                .as_ref()
                .and_then(|status| status.pod_ip.as_deref())
                .and_then(|ip| ip.parse().ok()),
            admin_port: pod_admin_port(pod),
        }
    }
}

pub struct MemberProbe {
    http: reqwest::Client,
    default_admin_port: i32,
}

#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Elapsed(#[from] tokio::time::error::Elapsed),
    #[error("{0}")]
    Observation(String),
}

#[derive(Deserialize)]
struct ZabState {
    myid: Option<i32>,
    is_leader: Option<bool>,
    zabstate: Option<String>,
    zab_epoch: Option<i64>,
    voting: Option<bool>,
}

#[derive(Deserialize)]
struct Leader {
    leader_id: Option<i32>,
}

impl MemberProbe {
    pub fn new(default_admin_port: i32) -> Result<Self, ProbeError> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(ADMIN_TIMEOUT)
                .pool_max_idle_per_host(0)
                .build()?,
            default_admin_port,
        })
    }

    /// Probe one member. A partial observation still describes its identity
    /// but never contributes a synchronized vote after a probe failure.
    pub async fn observe(&self, pod: &PodRef) -> (RuntimeMember, Option<ProbeError>) {
        let mut status = RuntimeMember {
            id: pod.id,
            pod_name: pod.name.clone(),
            pod_ip: pod.ip.map(|ip| ip.to_string()).unwrap_or_default(),
            ..Default::default()
        };
        let error = if let Some(ip) = pod.ip {
            self.observe_ip(pod, ip, &mut status).await.err()
        } else {
            None
        };
        (status, error)
    }

    async fn observe_ip(
        &self,
        pod: &PodRef,
        ip: IpAddr,
        status: &mut RuntimeMember,
    ) -> Result<(), ProbeError> {
        let port = pod.admin_port.unwrap_or(self.default_admin_port);
        if port <= 0 {
            let (mode, epoch) = four_letter_mode(ip).await?;
            status.reachable = true;
            status.synced = matches!(mode.as_str(), "leader" | "follower");
            status.role = mode;
            status.epoch = epoch;
            return Ok(());
        }

        let addr = SocketAddr::new(
            ip,
            u16::try_from(port)
                .map_err(|_| ProbeError::Observation(format!("invalid AdminServer port {port}")))?,
        );
        let zab: ZabState = self.admin_command(addr, "zabstate").await?;
        let id = zab.myid.unwrap_or_default();
        let phase = zab.zabstate.as_deref().unwrap_or_default();
        if pod.id != id || phase != "broadcast" || zab.voting.is_none() {
            return Err(ProbeError::Observation(format!(
                "member {} is not in Zab broadcast (myid={id}, phase={})",
                pod.id,
                GoQuoted(phase.as_bytes())
            )));
        }
        let leader: Leader = self.admin_command(addr, "leader").await?;
        let leader = leader.leader_id.unwrap_or_default();
        let is_leader = zab.is_leader.unwrap_or_default();
        if leader <= 0 || is_leader != (leader == id) {
            return Err(ProbeError::Observation(format!(
                "member {} has no consistent leader identity",
                pod.id
            )));
        }
        status.role = if is_leader { "leader" } else { "follower" }.into();
        status.reachable = true;
        status.synced = true;
        status.voting = zab.voting;
        status.leader_id = leader;
        status.epoch = zab.zab_epoch.unwrap_or_default();
        Ok(())
    }

    async fn admin_command<T: serde::de::DeserializeOwned>(
        &self,
        addr: SocketAddr,
        command: &str,
    ) -> Result<T, ProbeError> {
        let response = self
            .http
            .get(format!("http://{addr}/commands/{command}"))
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(ProbeError::Observation(format!(
                "admin server returned {}",
                response.status()
            )));
        }
        let mut response = response;
        let mut body = Vec::new();
        while body.len() < READ_LIMIT {
            let Some(chunk) = response.chunk().await? else {
                break;
            };
            let remaining = READ_LIMIT - body.len();
            body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        }
        // Go's json.Decoder accepts the first JSON value from the stream.
        Ok(T::deserialize(&mut serde_json::Deserializer::from_slice(
            &body,
        ))?)
    }
}

async fn four_letter_mode(ip: IpAddr) -> Result<(String, i64), ProbeError> {
    let mut stream =
        timeout(ADMIN_TIMEOUT, TcpStream::connect(SocketAddr::new(ip, 2181))).await??;
    stream.write_all(b"srvr\n").await?;
    let mut body = Vec::new();
    timeout(
        ADMIN_TIMEOUT,
        stream.take(READ_LIMIT as u64).read_to_end(&mut body),
    )
    .await??;
    let mut mode = String::new();
    let mut epoch = None;
    for line in String::from_utf8_lossy(&body).lines().map(str::trim) {
        if let Some(value) = line.strip_prefix("Mode:") {
            mode = value.trim().to_lowercase();
        }
        if let Some(value) = line.strip_prefix("Zxid:") {
            let value = value.trim();
            if let Ok(zxid) = u64::from_str_radix(value.strip_prefix("0x").unwrap_or(value), 16) {
                epoch = Some((zxid >> 32) as i64);
            }
        }
    }
    match epoch {
        Some(epoch) if !mode.is_empty() => Ok((mode, epoch)),
        _ => Err(ProbeError::Observation(
            "no Mode or Zxid in 4lw response".into(),
        )),
    }
}
