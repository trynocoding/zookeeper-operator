use std::task::{Context, Poll};

use futures::future::BoxFuture;
use http::{Request, Response};
use kube::{
    Client, Config,
    client::{Body, ClientBuilder},
};
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder, core::Collector,
};
use tower::{Service, layer::layer_fn};

use crate::admission;

pub(crate) const CONTROLLER: &str = "zookeepercluster";
const RECONCILE_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.6, 0.7, 0.8, 0.9,
    1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 15.0, 20.0,
    25.0, 30.0, 40.0, 50.0, 60.0,
];

pub struct Metrics {
    registry: Registry,
    pub(crate) reconcile_total: IntCounterVec,
    pub(crate) reconcile_errors: IntCounterVec,
    terminal_errors: IntCounterVec,
    pub(crate) reconcile_panics: IntCounterVec,
    pub(crate) reconcile_time: HistogramVec,
    max_workers: IntGaugeVec,
    pub(crate) workers: IntGaugeVec,
    pub(crate) webhook_requests: IntCounterVec,
    pub(crate) webhook_latency: HistogramVec,
    pub(crate) webhook_in_flight: IntGaugeVec,
    pub(crate) leader: IntGaugeVec,
    api_requests: IntCounterVec,
}

impl Metrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        #[cfg(target_os = "linux")]
        registry.register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        ))?;
        let controller = &["controller"];
        let webhook = &["webhook"];
        let metrics = Self {
            reconcile_total: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "controller_runtime_reconcile_total",
                        "Total number of reconciliations per controller",
                    ),
                    &["controller", "result"],
                )?,
            )?,
            reconcile_errors: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "controller_runtime_reconcile_errors_total",
                        "Total number of reconciliation errors per controller",
                    ),
                    controller,
                )?,
            )?,
            terminal_errors: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "controller_runtime_terminal_reconcile_errors_total",
                        "Total number of terminal reconciliation errors per controller",
                    ),
                    controller,
                )?,
            )?,
            reconcile_panics: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "controller_runtime_reconcile_panics_total",
                        "Total number of reconciliation panics per controller",
                    ),
                    controller,
                )?,
            )?,
            reconcile_time: register(
                &registry,
                HistogramVec::new(
                    HistogramOpts::new(
                        "controller_runtime_reconcile_time_seconds",
                        "Length of time per reconciliation per controller",
                    )
                    .buckets(RECONCILE_BUCKETS.to_vec()),
                    controller,
                )?,
            )?,
            max_workers: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "controller_runtime_max_concurrent_reconciles",
                        "Maximum number of concurrent reconciles per controller",
                    ),
                    controller,
                )?,
            )?,
            workers: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "controller_runtime_active_workers",
                        "Number of currently used workers per controller",
                    ),
                    controller,
                )?,
            )?,
            webhook_requests: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "controller_runtime_webhook_requests_total",
                        "Total number of admission requests by HTTP status code.",
                    ),
                    &["webhook", "code"],
                )?,
            )?,
            webhook_latency: register(
                &registry,
                HistogramVec::new(
                    HistogramOpts::new(
                        "controller_runtime_webhook_latency_seconds",
                        "Histogram of the latency of processing admission requests",
                    )
                    .buckets(vec![f64::INFINITY]),
                    webhook,
                )?,
            )?,
            webhook_in_flight: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "controller_runtime_webhook_requests_in_flight",
                        "Current number of admission requests being served.",
                    ),
                    webhook,
                )?,
            )?,
            leader: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "leader_election_master_status",
                        "Gauge of if the reporting system is master of the relevant lease, 0 indicates backup, 1 indicates master. 'name' is the string used to identify the lease. Please make sure to group by name.",
                    ),
                    &["name"],
                )?,
            )?,
            api_requests: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "rest_client_requests_total",
                        "Number of HTTP requests, partitioned by status code, method, and host.",
                    ),
                    &["code", "method", "host"],
                )?,
            )?,
            registry,
        };
        for code in ["200", "500"] {
            metrics
                .webhook_requests
                .with_label_values(&[admission::PATH, code])
                .inc_by(0);
        }
        metrics
            .webhook_in_flight
            .with_label_values(&[admission::PATH])
            .set(0);
        Ok(metrics)
    }

    pub(crate) fn start_controller(&self) {
        for result in ["error", "requeue_after", "requeue", "success"] {
            self.reconcile_total
                .with_label_values(&[CONTROLLER, result])
                .inc_by(0);
        }
        for counter in [
            &self.reconcile_errors,
            &self.terminal_errors,
            &self.reconcile_panics,
        ] {
            counter.with_label_values(&[CONTROLLER]).inc_by(0);
        }
        self.workers.with_label_values(&[CONTROLLER]).set(0);
        self.max_workers.with_label_values(&[CONTROLLER]).set(1);
    }

    pub(crate) fn encode(&self, output: &mut Vec<u8>) -> Result<(), prometheus::Error> {
        TextEncoder::new().encode(&self.registry.gather(), output)
    }

    pub fn kube_client(&self, mut config: Config) -> Result<Client, kube::Error> {
        // A PDB denial must trigger fresh observation before the next eviction.
        config.default_retry = false;
        let host = config
            .cluster_url
            .authority()
            .map(|name| name.as_str())
            .unwrap_or("none")
            .to_owned();
        let counter = self.api_requests.clone();
        Ok(ClientBuilder::try_from(config)?
            .with_layer(&layer_fn(move |inner| RequestMetrics {
                inner,
                host: host.clone(),
                counter: counter.clone(),
            }))
            .build())
    }
}

struct RequestMetrics<S> {
    inner: S,
    host: String,
    counter: IntCounterVec,
}

impl<S, B> Service<Request<Body>> for RequestMetrics<S>
where
    S: Service<Request<Body>, Response = Response<B>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let method = request.method().clone();
        let host = self.host.clone();
        let counter = self.counter.clone();
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = response.await;
            let status = response.as_ref().ok().map(Response::status);
            let code = status.as_ref().map_or("<error>", http::StatusCode::as_str);
            counter
                .with_label_values(&[code, method.as_str(), &host])
                .inc();
            response
        })
    }
}

fn register<T: Collector + Clone + 'static>(
    registry: &Registry,
    collector: T,
) -> Result<T, prometheus::Error> {
    registry.register(Box::new(collector.clone()))?;
    Ok(collector)
}

pub(crate) struct Active(IntGauge);

impl Active {
    pub(crate) fn new(gauge: IntGauge) -> Self {
        gauge.inc();
        Self(gauge)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.dec();
    }
}
