mod flags;

use std::{env, fs, io, path::Path, process::ExitCode, sync::Arc};

use kube::{
    Config,
    config::{KubeConfigOptions, Kubeconfig},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::fmt::{format::Writer, time::FormatTime};
use zk_kubernetes::Kubernetes;
use zk_manager::{
    metrics::Metrics,
    runtime::{self, LEADER_NAMESPACE_FILE},
    server::Servers,
};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() -> ExitCode {
    let options = match flags::read() {
        Ok(Some(options)) => options,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            flags::usage();
            return ExitCode::from(2);
        }
    };
    init_logging(&options);
    tracing::info!(
        target: "setup",
        version = option_env!("ZK_VERSION").unwrap_or("dev"),
        gitSHA = option_env!("ZK_GIT_SHA").unwrap_or("unknown"),
        buildDate = option_env!("ZK_BUILD_DATE").unwrap_or("unknown"),
        "starting zookeeper-operator",
    );
    match run(&options).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(target: "setup", %error, "manager exited with error");
            ExitCode::FAILURE
        }
    }
}

async fn run(options: &flags::Options) -> Result<(), Error> {
    let config = load_config(options.get("kubeconfig"))
        .await
        .map_err(|error| io::Error::other(format!("unable to get kubeconfig: {error}")))?;
    let metrics = Arc::new(Metrics::new()?);
    let kube = Kubernetes::from_client(metrics.kube_client(config)?);
    let leader = if options.get("leader-elect") == "true" {
        Some(fs::read_to_string(LEADER_NAMESPACE_FILE).map_err(|source| {
            let reason = if source.kind() == io::ErrorKind::NotFound {
                "not running in-cluster, please specify LeaderElectionNamespace".into()
            } else {
                format!("error reading namespace file: {source}")
            };
            io::Error::other(format!(
                "unable to find leader election namespace: {reason}"
            ))
        })?)
    } else {
        None
    };
    let servers = Servers::bind(
        options.get("health-probe-bind-address"),
        options.get("metrics-bind-address"),
        options.get("webhook-port").parse::<i32>()?,
        options.get("webhook-cert-dir").into(),
    )
    .await?;
    let token = CancellationToken::new();
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let serve = servers.run(token.clone(), metrics.clone());
    let controller = runtime::run(
        kube,
        options.get("watch-namespace").into(),
        options.get("cluster-domain").into(),
        leader,
        token.clone(),
        metrics,
    );
    tokio::pin!(serve, controller);
    tracing::info!(target: "setup", "starting manager");
    tokio::select! {
        _ = term.recv() => {}
        _ = interrupt.recv() => {}
        result = &mut serve => {
            token.cancel();
            controller.await?;
            return result.map_err(Into::into);
        }
        result = &mut controller => {
            token.cancel();
            serve.await?;
            return result;
        }
    }
    token.cancel();
    tokio::select! {
        result = async { tokio::try_join!(async { serve.await.map_err(Error::from) }, controller) } => {
            result?;
            Ok(())
        }
        _ = term.recv() => std::process::exit(1),
        _ = interrupt.recv() => std::process::exit(1),
    }
}

async fn load_config(path: &str) -> Result<Config, Error> {
    let options = KubeConfigOptions::default();
    if !path.is_empty() {
        let kubeconfig = Kubeconfig::read_from(Path::new(path))?;
        return Ok(Config::from_custom_kubeconfig(kubeconfig, &options).await?);
    }
    if env::var_os("KUBECONFIG").is_none_or(|paths| paths.is_empty())
        && let Ok(config) = Config::incluster()
    {
        return Ok(config);
    }
    Ok(Config::from_kubeconfig(&options).await?)
}

struct LogTime(String);

impl FormatTime for LogTime {
    fn format_time(&self, writer: &mut Writer<'_>) -> std::fmt::Result {
        let now = OffsetDateTime::now_utc();
        let nanos = now.unix_timestamp_nanos();
        match self.0.as_str() {
            "nanos" => write!(writer, "{nanos}"),
            "millis" => write!(writer, "{}", nanos / 1_000_000),
            "rfc3339" => write!(
                writer,
                "{}",
                now.replace_nanosecond(0)
                    .unwrap()
                    .format(&Rfc3339)
                    .map_err(|_| std::fmt::Error)?
            ),
            "rfc3339nano" | "iso8601" => write!(
                writer,
                "{}",
                now.format(&Rfc3339).map_err(|_| std::fmt::Error)?
            ),
            _ => write!(writer, "{}.{:09}", now.unix_timestamp(), now.nanosecond()),
        }
    }
}

fn init_logging(options: &flags::Options) {
    use tracing::level_filters::LevelFilter;
    let dev = options.get("zap-devel") == "true";
    let level = match options.get("zap-log-level").to_ascii_lowercase().as_str() {
        "info" => LevelFilter::INFO,
        "debug" => LevelFilter::DEBUG,
        "error" => LevelFilter::ERROR,
        "panic" => LevelFilter::OFF,
        "" if dev => LevelFilter::DEBUG,
        "" => LevelFilter::INFO,
        _ => LevelFilter::TRACE,
    };
    let builder = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_ansi(false)
        .with_writer(io::stderr)
        .with_timer(LogTime(
            options.get("zap-time-encoding").to_ascii_lowercase(),
        ));
    let encoder = options.get("zap-encoder");
    if encoder.eq_ignore_ascii_case("console") || (encoder.is_empty() && dev) {
        builder.init();
    } else {
        builder.json().flatten_event(true).init();
    }
}
