use std::fmt::{self, Write as _};

use ensemble_config::{GoQuoted, Member};
use sha2::{Digest, Sha256};
use zk_api::ZookeeperCluster;

use crate::duration::{HOUR, parse_duration};

pub(crate) const CLIENT_PORT: i32 = 2181;
pub(crate) const SECURE_CLIENT_PORT: i32 = 2282;
pub(crate) const QUORUM_PORT: i32 = 2888;
pub(crate) const ELECTION_PORT: i32 = 3888;
const LOOPBACK_CLIENT_HOST: &str = "127.0.0.1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    InvalidPurgeInterval { value: String, detail: String },
    NegativePurgeInterval,
    FractionalPurgeInterval(String),
    InvalidWhitelistEntry(String),
    MissingProbeCommands,
    InvalidExtraSyntax(String),
    ReservedProperty(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPurgeInterval { value, detail } => {
                write!(out, "config.autopurge.purgeInterval {} is not a duration: {detail}", GoQuoted(value.as_bytes()))
            }
            Self::NegativePurgeInterval => out.write_str("config.autopurge.purgeInterval must not be negative"),
            Self::FractionalPurgeInterval(value) => write!(out,
                "config.autopurge.purgeInterval {} must be a whole number of hours", GoQuoted(value.as_bytes())),
            Self::InvalidWhitelistEntry(value) => write!(out,
                "4lw.commands.whitelist entry {} is not a lowercase 4lw command name", GoQuoted(value.as_bytes())),
            Self::MissingProbeCommands => out.write_str("4lw.commands.whitelist must contain ruok and srvr when adminServer.enabled is false"),
            Self::InvalidExtraSyntax(key) => write!(out,
                "config.extra key {} or its value contains unsupported properties syntax", GoQuoted(key.as_bytes())),
            Self::ReservedProperty(key) => write!(out,
                "config.extra key {} is reserved by the operator", GoQuoted(key.as_bytes())),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Renders the static settings from the CR as received, including its API defaults.
pub fn render_zoo_cfg(cluster: &ZookeeperCluster) -> Result<String, ConfigError> {
    let spec = &cluster.spec;
    let config = &spec.config;
    let purge_interval = purge_hours(&config.autopurge.purge_interval)?;
    let mut text = String::new();
    let mut line = |key, value: &dyn fmt::Display| {
        // Writing to a String cannot fail.
        writeln!(text, "{key}={value}").expect("rendering a configuration string");
    };

    line("tickTime", &config.tick_time);
    line("initLimit", &config.init_limit);
    line("syncLimit", &config.sync_limit);
    line("dataDir", &"/data");
    if spec.storage.transaction_log.is_some() {
        line("dataLogDir", &"/datalog");
    }
    line("clientPort", &CLIENT_PORT);
    if spec.client_tls.is_some() {
        line("clientPortAddress", &LOOPBACK_CLIENT_HOST);
        line("secureClientPort", &SECURE_CLIENT_PORT);
        line(
            "serverCnxnFactory",
            &"org.apache.zookeeper.server.NettyServerCnxnFactory",
        );
        line("client.portUnification", &false);
        line("ssl.clientAuth", &"none");
        line("ssl.keyStore.location", &"/client-tls/server.pem");
        line("ssl.keyStore.type", &"PEM");
    }
    line("maxClientCnxns", &config.max_client_cnxns.unwrap_or(60));
    line("globalOutstandingLimit", &config.global_outstanding_limit);
    line("snapCount", &config.snap_count);
    line("preAllocSize", &config.pre_alloc_size);
    line(
        "autopurge.snapRetainCount",
        &config.autopurge.snap_retain_count,
    );
    line("autopurge.purgeInterval", &purge_interval);
    let admin_enabled = config.admin_server.enabled.unwrap_or(true);
    line("admin.enableServer", &admin_enabled);
    line("admin.serverPort", &config.admin_server.port);
    if config.metrics.enabled.unwrap_or(true) {
        line(
            "metricsProvider.className",
            &"org.apache.zookeeper.metrics.prometheus.PrometheusMetricsProvider",
        );
        line("metricsProvider.httpPort", &config.metrics.port);
        line("metricsProvider.exportJvmInfo", &true);
    }
    let commands: Vec<_> = if config.four_letter_word_whitelist.is_empty() {
        vec!["ruok", "srvr", "mntr"]
    } else {
        config
            .four_letter_word_whitelist
            .iter()
            .map(String::as_str)
            .collect()
    };
    if let Some(&command) = commands.iter().find(|command| {
        command.is_empty() || !command.bytes().all(|byte| byte.is_ascii_lowercase())
    }) {
        return Err(ConfigError::InvalidWhitelistEntry(command.into()));
    }
    if !admin_enabled
        && ["ruok", "srvr"]
            .iter()
            .any(|command| !commands.contains(command))
    {
        return Err(ConfigError::MissingProbeCommands);
    }
    line("4lw.commands.whitelist", &commands.join(","));
    line("dynamicConfigFile", &"/data/zoo.cfg.dynamic");
    line("reconfigEnabled", &true);
    line("standaloneEnabled", &false);
    if spec.client_auth.is_some() {
        line(
            "authProvider.1",
            &"org.apache.zookeeper.server.auth.SASLAuthenticationProvider",
        );
        line("sessionRequireClientSASLAuth", &true);
        line("fips-mode", &false);
    }
    for (key, value) in &config.extra {
        if key.is_empty()
            || key.contains(['=', ':', '#', '!', '\\'])
            || key.chars().any(|ch| ch <= ' ')
            || value.contains(['\r', '\n', '\\'])
        {
            return Err(ConfigError::InvalidExtraSyntax(key.clone()));
        }
        let lower = lower_property(key);
        if reserved_property(&lower)
            || operator_owned_property(&lower)
            || ["server.", "group.", "weight."]
                .iter()
                .any(|prefix| lower.starts_with(prefix))
        {
            return Err(ConfigError::ReservedProperty(key.clone()));
        }
        line(key, value);
    }
    Ok(text)
}

pub(crate) fn lower_property(key: &str) -> String {
    // Reserved keys and prefixes are ASCII. Go simple lowercase maps these two
    // non-ASCII characters to ASCII; the rest cannot match an ASCII character.
    key.chars()
        .map(|ch| match ch {
            'İ' => 'i',
            'K' => 'k',
            _ => ch.to_ascii_lowercase(),
        })
        .collect()
}

pub(crate) fn operator_owned_property(key: &str) -> bool {
    matches!(
        key,
        "clientport"
            | "clientportaddress"
            | "secureclientport"
            | "secureclientportaddress"
            | "servercnxnfactory"
            | "client.portunification"
            | "portunification"
            | "sslquorum"
            | "sslquorumreloadcertfiles"
            | "sessionrequireclientsaslauth"
            | "requireclientauthscheme"
            | "allowsaslfailedclients"
            | "superuser"
            | "fips-mode"
            | "enforce.auth.enabled"
            | "enforce.auth.schemes"
    ) || ["ssl.", "admin.", "authprovider.", "sasl.", "superuser."]
        .iter()
        .any(|prefix| key.starts_with(prefix))
}

fn reserved_property(key: &str) -> bool {
    matches!(
        key,
        "datadir"
            | "datalogdir"
            | "dynamicconfigfile"
            | "standaloneenabled"
            | "reconfigenabled"
            | "metricsprovider.classname"
            | "metricsprovider.httpport"
            | "metricsprovider.exportjvminfo"
            | "4lw.commands.whitelist"
            | "ticktime"
            | "initlimit"
            | "synclimit"
            | "maxclientcnxns"
            | "globaloutstandinglimit"
            | "snapcount"
            | "preallocsize"
            | "autopurge.snapretaincount"
            | "autopurge.purgeinterval"
            | "quorumlistenonallips"
            | "skipacl"
            | "digestauthenticationprovider.superdigest"
    )
}

fn purge_hours(value: &str) -> Result<u64, ConfigError> {
    if value.is_empty() {
        return Ok(0);
    }
    let nanos = parse_duration(value).map_err(|err| ConfigError::InvalidPurgeInterval {
        value: value.into(),
        detail: format!("time: {err} {}", crate::duration::TimeQuoted(value)),
    })?;
    let nanos = u64::try_from(nanos).map_err(|_| ConfigError::NegativePurgeInterval)?;
    if !nanos.is_multiple_of(HOUR) {
        return Err(ConfigError::FractionalPurgeInterval(value.into()));
    }
    Ok(nanos / HOUR)
}

/// Renders either the plain or JSON-pattern logback.xml from the Go baseline.
pub fn render_logback(level: &str, format: &str) -> String {
    let level = if level.is_empty() { "INFO" } else { level };
    let pattern = if format == "json" {
        r#"{"ts":"%d{ISO8601}","level":"%level","logger":"%logger{36}","msg":"%msg"}%n"#
    } else {
        "%d{ISO8601} [myid:%X{myid}] %-5level [%thread] %logger{36} - %msg%n"
    };
    format!(
        r#"<configuration>
  <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
    <encoder>
      <pattern>{pattern}</pattern>
    </encoder>
  </appender>
  <root level="{level}">
    <appender-ref ref="CONSOLE"/>
  </root>
</configuration>
"#
    )
}

/// Returns one seed line per member, in ascending unique member ID order.
pub fn render_dynamic_seed(members: &[Member]) -> Vec<u8> {
    let mut sorted: Vec<_> = members.iter().collect();
    sorted.sort_by_key(|member| member.id);
    let mut seed = Vec::new();
    for member in sorted {
        seed.extend(member.server_line());
        seed.push(b'\n');
    }
    seed
}

/// Computes the first 16 hexadecimal characters of SHA-256 over the static files.
pub fn config_hash(zoo_cfg: &[u8], logback: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(zoo_cfg);
    hash.update([0]);
    hash.update(logback);
    let mut result = String::with_capacity(16);
    for byte in hash.finalize().iter().take(8) {
        write!(result, "{byte:02x}").expect("formatting a configuration hash");
    }
    result
}

/// Constructs the initial ensemble from a validated CR's desired replica count.
pub fn seed_members(cluster: &ZookeeperCluster, cluster_domain: &str) -> Vec<Member> {
    (1..=cluster.spec.replicas)
        .map(|id| ensemble_member(cluster, cluster_domain, id))
        .collect()
}

/// Constructs the dynamic membership entry for one StatefulSet identity.
pub fn ensemble_member(cluster: &ZookeeperCluster, cluster_domain: &str, id: i32) -> Member {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or_default();
    let client_host = if cluster.spec.client_tls.is_some() {
        LOOPBACK_CLIENT_HOST.as_bytes()
    } else {
        b""
    };
    Member {
        id,
        host: format!(
            "{name}-{}.{name}-headless.{namespace}.svc.{cluster_domain}",
            id.wrapping_sub(1)
        )
        .into_bytes(),
        role: b"participant".to_vec(),
        quorum_port: QUORUM_PORT,
        election_port: ELECTION_PORT,
        client_port: CLIENT_PORT,
        client_host: client_host.to_vec(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedConfig {
    pub zoo_cfg: String,
    pub logback: String,
    pub dynamic_seed: Vec<u8>,
    pub hash: String,
}

pub fn render_config(
    cluster: &ZookeeperCluster,
    members: &[Member],
) -> Result<RenderedConfig, ConfigError> {
    let zoo_cfg = render_zoo_cfg(cluster)?;
    let logging = &cluster.spec.observability.logging;
    let logback = render_logback(&logging.level, &logging.format);
    let hash = config_hash(zoo_cfg.as_bytes(), logback.as_bytes());
    let dynamic_seed = render_dynamic_seed(members);
    Ok(RenderedConfig {
        zoo_cfg,
        logback,
        dynamic_seed,
        hash,
    })
}
