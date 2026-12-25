package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var planCount = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "zookeeper_operator_actions_total",
	Help: "Reconciliations reaching each action after resource application.",
}, []string{"action"})

var syncedVoters = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name:    "zookeeper_operator_ready_voters",
	Help:    "Ready synchronized voters per observation with known membership.",
	Buckets: []float64{0, 1, 2, 3, 4, 5, 7, 9, 15, 31},
})

func init() { metrics.Registry.MustRegister(planCount, syncedVoters) }
