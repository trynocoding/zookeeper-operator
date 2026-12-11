use std::{
    convert::Infallible,
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use rustls::{
    ServerConfig,
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    task::JoinSet,
    time::{interval, timeout},
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::{
    admission,
    client_tls::key_pair,
    metrics::{Active, Metrics},
};

pub struct Servers {
    probe: Option<TcpListener>,
    metrics: Option<TcpListener>,
    webhook: TcpListener,
    cert_dir: PathBuf,
}

impl Servers {
    pub async fn bind(
        probe: &str,
        metrics: &str,
        port: i32,
        cert_dir: PathBuf,
    ) -> io::Result<Self> {
        let probe = optional_listener(probe).await?;
        let metrics = optional_listener(if metrics.is_empty() { ":8080" } else { metrics }).await?;
        let webhook = TcpListener::bind(format!("[::]:{port}")).await?;
        Ok(Self {
            probe,
            metrics,
            webhook,
            cert_dir,
        })
    }

    pub async fn run(self, stop: CancellationToken, metrics: Arc<Metrics>) -> io::Result<()> {
        let ready = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        if let Some(listener) = self.probe {
            tasks.spawn(run_plain(
                listener,
                Endpoint::Probe(ready.clone()),
                stop.clone(),
            ));
        }
        if let Some(listener) = self.metrics {
            tasks.spawn(run_plain(
                listener,
                Endpoint::Metrics(self.cert_dir.clone(), metrics.clone()),
                stop.clone(),
            ));
        }
        tasks.spawn(run_webhook(
            self.webhook,
            self.cert_dir,
            ready,
            stop.clone(),
            metrics,
        ));
        let outcome = tasks.join_next().await.transpose()?.unwrap_or(Ok(()));
        stop.cancel();
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = result? {
                tracing::warn!(%error, "HTTP service exited");
            }
        }
        outcome
    }
}

async fn optional_listener(address: &str) -> io::Result<Option<TcpListener>> {
    if matches!(address, "" | "0") {
        return Ok(None);
    }
    let address = if address.starts_with(':') {
        format!("[::]{address}")
    } else {
        address.into()
    };
    TcpListener::bind(address).await.map(Some)
}

#[derive(Clone)]
enum Endpoint {
    Probe(Arc<AtomicBool>),
    Metrics(PathBuf, Arc<Metrics>),
    Webhook(Arc<Metrics>),
}

impl Endpoint {
    async fn respond(
        &self,
        request: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        Ok(match self {
            Self::Webhook(metrics) if request.uri().path() == admission::PATH => {
                let labels = [admission::PATH];
                let _active = Active::new(metrics.webhook_in_flight.with_label_values(&labels));
                let _timer = metrics
                    .webhook_latency
                    .with_label_values(&labels)
                    .start_timer();
                let response = admission::serve(request).await;
                metrics
                    .webhook_requests
                    .with_label_values(&[admission::PATH, response.status().as_str()])
                    .inc();
                response
            }
            Self::Webhook(_) => not_found(),
            Self::Probe(ready) => health(&request, ready.load(Ordering::Acquire)),
            Self::Metrics(dir, metrics) if request.uri().path() == "/metrics" => {
                let mut output = certificate_metrics(dir).into_bytes();
                match metrics.encode(&mut output) {
                    Ok(()) => response(
                        StatusCode::OK,
                        "text/plain; version=0.0.4; charset=utf-8",
                        output,
                    ),
                    Err(error) => response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "text/plain; charset=utf-8",
                        error.to_string(),
                    ),
                }
            }
            Self::Metrics(_, _) => not_found(),
        })
    }
}

async fn run_plain(
    listener: TcpListener,
    endpoint: Endpoint,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(_) = connections.join_next() => {}
            connection = listener.accept() => {
                let (socket, _) = connection?;
                connections.spawn(serve_connection(socket, endpoint.clone(), stop.clone()));
            }
        }
    }
    drop(listener);
    while connections.join_next().await.is_some() {}
    Ok(())
}

async fn serve_connection(
    socket: impl AsyncRead + AsyncWrite + Unpin + 'static,
    endpoint: Endpoint,
    stop: CancellationToken,
) {
    let service = service_fn(move |request| {
        let endpoint = endpoint.clone();
        async move { endpoint.respond(request).await }
    });
    let builder = auto::Builder::new(TokioExecutor::new());
    let connection = builder.serve_connection(TokioIo::new(socket), service);
    tokio::pin!(connection);
    tokio::select! {
        result = &mut connection => {
            if let Err(error) = result {
                tracing::debug!(%error, "HTTP connection closed");
            }
        }
        () = stop.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = timeout(Duration::from_secs(5), connection).await;
        }
    }
}

#[derive(Debug)]
struct Certificate(RwLock<Arc<CertifiedKey>>);

impl ResolvesServerCert for Certificate {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.0.read().ok().map(|key| key.clone())
    }
}

fn load_files(dir: &Path) -> io::Result<(Vec<u8>, Vec<u8>)> {
    // Resolve the projected-volume generation once. The pair must come from
    // the same directory when Kubernetes atomically switches its ..data link.
    let generation = dir.join("..data");
    let dir = match fs::canonicalize(&generation) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => dir.to_owned(),
        Err(error) => return Err(error),
    };
    Ok((
        fs::read(dir.join("tls.crt"))?,
        fs::read(dir.join("tls.key"))?,
    ))
}

fn certified_key((cert, key): &(Vec<u8>, Vec<u8>)) -> io::Result<Arc<CertifiedKey>> {
    key_pair(cert, key).map(Arc::new)
}

async fn run_webhook(
    listener: TcpListener,
    dir: PathBuf,
    ready: Arc<AtomicBool>,
    stop: CancellationToken,
    metrics: Arc<Metrics>,
) -> io::Result<()> {
    let mut last = load_files(&dir)?;
    let certificate = Arc::new(Certificate(RwLock::new(certified_key(&last)?)));
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_cert_resolver(certificate.clone());
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let mut refresh = interval(Duration::from_secs(1));
    let mut connections = JoinSet::new();
    ready.store(true, Ordering::Release);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(_) = connections.join_next() => {}
            _ = refresh.tick() => {
                match load_files(&dir) {
                    Ok(files) if files != last => match certified_key(&files) {
                        Ok(key) => {
                            *certificate.0.write().expect("TLS certificate lock") = key;
                            last = files;
                            tracing::info!("webhook TLS certificate updated");
                        }
                        Err(error) => tracing::warn!(%error, "unable to reload webhook TLS certificate"),
                    },
                    Ok(_) => {}
                    Err(error) => tracing::warn!(%error, "unable to read webhook TLS certificate"),
                }
            }
            connection = listener.accept() => {
                let (socket, _) = connection?;
                let acceptor = acceptor.clone();
                let stop = stop.clone();
                let metrics = metrics.clone();
                connections.spawn(async move {
                    if let Ok(Ok(socket)) = timeout(Duration::from_secs(10), acceptor.accept(socket)).await {
                        serve_connection(socket, Endpoint::Webhook(metrics), stop).await;
                    }
                });
            }
        }
    }
    ready.store(false, Ordering::Release);
    drop(listener);
    while connections.join_next().await.is_some() {}
    Ok(())
}

fn health(request: &Request<Incoming>, ready: bool) -> Response<Full<Bytes>> {
    let (check, healthy, specific) = match request.uri().path().trim_end_matches('/') {
        "/healthz" => ("healthz", true, false),
        "/healthz/healthz" => ("healthz", true, true),
        "/readyz" => ("webhook", ready, false),
        "/readyz/webhook" => ("webhook", ready, true),
        _ => return not_found(),
    };
    let parameters: Vec<_> = request
        .uri()
        .query()
        .unwrap_or_default()
        .split('&')
        .collect();
    let excluded = parameters.contains(&format!("exclude={check}").as_str());
    let verbose = parameters
        .iter()
        .any(|part| *part == "verbose" || part.starts_with("verbose="));
    let (code, body) = match (healthy, excluded && !specific, verbose && !specific) {
        (false, false, _) if specific => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error: webhook server has not been started yet\n".into(),
        ),
        (false, false, _) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("[-]{check} failed: reason withheld\nhealthz check failed\n"),
        ),
        (_, true, true) => (
            StatusCode::OK,
            format!("[+]{check} excluded: ok\nhealthz check passed\n"),
        ),
        (_, _, true) => (
            StatusCode::OK,
            format!("[+]{check} ok\nhealthz check passed\n"),
        ),
        _ => (StatusCode::OK, "ok".into()),
    };
    response(code, "text/plain; charset=utf-8", body)
}

fn not_found() -> Response<Full<Bytes>> {
    response(
        StatusCode::NOT_FOUND,
        "text/plain; charset=utf-8",
        "404 page not found\n",
    )
}

fn response(code: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(code)
        .header("Content-Type", content_type)
        .header("X-Content-Type-Options", "nosniff")
        .body(Full::new(body.into()))
        .unwrap()
}

fn certificate_metrics(dir: &Path) -> String {
    let mut metrics = String::new();
    for (file, suffix, help) in [
        (
            "ca.crt",
            "ca",
            "Expiry time of the mounted webhook CA certificate, in Unix seconds.",
        ),
        (
            "tls.crt",
            "serving_cert",
            "Expiry time of the mounted webhook serving certificate, in Unix seconds.",
        ),
    ] {
        let name = format!("zookeeper_operator_webhook_{suffix}_not_after_timestamp_seconds");
        let value = fs::read(dir.join(file))
            .ok()
            .and_then(|pem| zk_pki::not_after(&pem).ok())
            .map_or_else(|| "NaN".into(), |seconds| seconds.to_string());
        metrics.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
        ));
    }
    metrics
}
