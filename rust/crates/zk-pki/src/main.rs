mod flags;

use std::{
    env,
    fs::{self, DirBuilder, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    process::ExitCode,
    time::Duration,
};

use kube::{Client, Config, config::KubeConfigOptions};
use time::OffsetDateTime;
use tokio::signal::unix::{SignalKind, signal};
use zk_pki::{Certificates, Error, Options, file_error, new_root_material};

use flags::{Command, Invocation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(env::args().skip(1).collect()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("certtool: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Vec<String>) -> Result<(), Error> {
    match flags::parse(&args)? {
        Invocation::Help => Ok(()),
        Invocation::Version => {
            println!(
                "certtool {} ({}, {})",
                option_env!("ZK_VERSION").unwrap_or("dev"),
                option_env!("ZK_GIT_SHA").unwrap_or("unknown"),
                option_env!("ZK_BUILD_DATE").unwrap_or("unknown"),
            );
            Ok(())
        }
        Invocation::NewRoot(options, path) => write_root(&options, &path),
        Invocation::Cluster(options, command) => {
            let mut term =
                signal(SignalKind::terminate()).map_err(|err| Error::Invalid(err.to_string()))?;
            tokio::select! {
                result = run_cluster(&options, command) => result,
                _ = tokio::signal::ctrl_c() => Err(Error::Invalid("context canceled".into())),
                _ = term.recv() => Err(Error::Invalid("context canceled".into())),
            }
        }
    }
}

async fn run_cluster(options: &Options, command: Command) -> Result<(), Error> {
    let mut config = match Config::from_kubeconfig(&KubeConfigOptions::default()).await {
        Ok(config) => config,
        Err(err) => Config::incluster().map_err(|_| kubeconfig_error(err))?,
    };
    config.default_retry = false;
    config.connect_timeout = Some(Duration::from_secs(20));
    config.read_timeout = Some(Duration::from_secs(20));
    config.write_timeout = Some(Duration::from_secs(20));
    let certificates = Certificates::new(Client::try_from(config)?, options);
    let now = OffsetDateTime::now_utc();
    match command {
        Command::Bootstrap => certificates.ensure(now, false).await,
        Command::Renew => certificates.ensure(now, true).await,
        Command::Inject => certificates.inject(now).await,
    }
}

fn kubeconfig_error(error: kube::config::KubeconfigError) -> Error {
    // client-go's default loader gives this diagnostic when there is no active configuration.
    use kube::config::KubeconfigError;
    match error {
        KubeconfigError::CurrentContextNotSet | KubeconfigError::ReadConfig(..) =>
            Error::Invalid("invalid configuration: no configuration has been provided, try setting KUBERNETES_MASTER environment variable".into()),
        error => Error::Invalid(error.to_string()),
    }
}

fn write_root(options: &Options, dir: &Path) -> Result<(), Error> {
    let material = new_root_material(options, OffsetDateTime::now_utc())?;
    DirBuilder::new()
        .mode(0o700)
        .create(dir)
        .map_err(|err| file_error("mkdir", dir, &err))?;
    for (name, value) in material {
        let path = dir.join(name);
        let result = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .and_then(|mut file| file.write_all(&value.0));
        if let Err(error) = result {
            let error = file_error("open", &path, &error);
            if let Err(cleanup) = fs::remove_dir_all(dir) {
                return Err(Error::Invalid(format!(
                    "{error}\n{}",
                    file_error("unlinkat", dir, &cleanup)
                )));
            }
            return Err(error);
        }
    }
    Ok(())
}
