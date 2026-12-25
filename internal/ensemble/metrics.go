package ensemble

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var probeLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name: "zookeeper_operator_member_probe_duration_seconds",
	Help: "Duration of a single member probe.",
})

var probeFailures = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "zookeeper_operator_member_probe_failures_total",
	Help: "Failed member probes.",
})

func init() { metrics.Registry.MustRegister(probeLatency, probeFailures) }
