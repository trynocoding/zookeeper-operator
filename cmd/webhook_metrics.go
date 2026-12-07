package main

import (
	"math"
	"os"
	"path/filepath"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/zookeeper-operator/zookeeper-operator/internal/webhookcert"
)

func registerWebhookCertificateMetrics(dir string) {
	for _, file := range []struct{ name, metric, help string }{
		{"tls.crt", "zookeeper_operator_webhook_serving_cert_not_after_timestamp_seconds", "Expiry time of the mounted webhook serving certificate, in Unix seconds."},
		{webhookcert.CACert, "zookeeper_operator_webhook_ca_not_after_timestamp_seconds", "Expiry time of the mounted webhook CA certificate, in Unix seconds."},
	} {
		metrics.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: file.metric, Help: file.help}, func() float64 {
			pem, err := os.ReadFile(filepath.Join(dir, file.name))
			if err != nil {
				return math.NaN()
			}
			expiry, err := webhookcert.NotAfter(pem)
			if err != nil {
				return math.NaN()
			}
			return float64(expiry.Unix())
		}))
	}
}
