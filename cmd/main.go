package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/api"
	"github.com/zookeeper-operator/zookeeper-operator/internal/controller"
	"github.com/zookeeper-operator/zookeeper-operator/internal/version"
	webhookv1alpha1 "github.com/zookeeper-operator/zookeeper-operator/internal/webhook/v1alpha1"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		apiAddr, apiAuthDir  string
		metricsAddr          string
		probeAddr            string
		enableLeaderElection bool
		watchNamespace       string
		maxConcurrent        int
		clusterDomain        string
		webhookCertDir       string
		webhookPort          int
	)
	flag.StringVar(&apiAddr, "api-bind-address", "", "Console HTTPS address. Empty disables the API.")
	flag.StringVar(&apiAuthDir, "api-auth-dir", "", "Directory containing the Basic auth Secret username and password files.")
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the health probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for controller manager.")
	flag.StringVar(&watchNamespace, "watch-namespace", "", "Namespace to watch. Empty means all namespaces.")
	flag.StringVar(&clusterDomain, "cluster-domain", "cluster.local", "Kubernetes cluster DNS domain.")
	flag.StringVar(&webhookCertDir, "webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs", "Directory containing the webhook TLS certificate and key.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port the validating webhook server listens on.")
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.IntVar(&maxConcurrent, "max-concurrent-reconciles", 2, "Maximum number of clusters reconciled concurrently.")
	flag.Parse()
	if maxConcurrent < 1 {
		flag.Usage()
		os.Exit(2)
	}

	registerWebhookCertificateMetrics(webhookCertDir)
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	logger := ctrl.Log.WithName("setup")
	logger.Info("starting zookeeper-operator", "version", version.Version, "gitSHA", version.GitSHA, "buildDate", version.BuildDate)

	mgrOptions := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "zookeeper-operator.zookeeper.operator.io",
		WebhookServer:          webhook.NewServer(webhook.Options{Port: webhookPort, CertDir: webhookCertDir}),
	}
	if watchNamespace != "" {
		mgrOptions.Cache = cache.Options{
			DefaultNamespaces: map[string]cache.Config{watchNamespace: {}},
		}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), mgrOptions)
	if err != nil {
		logger.Error(err, "unable to create manager")
		os.Exit(1)
	}

	reconciler := &controller.ClusterReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                mgr.GetEventRecorderFor("zookeeper-operator"),
		ClusterDomain:           clusterDomain,
		MaxConcurrentReconciles: maxConcurrent,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		logger.Error(err, "unable to create controller")
		os.Exit(1)
	}

	if err := ctrl.NewWebhookManagedBy(mgr).
		For(&v1alpha1.ZookeeperCluster{}).
		WithValidator(&webhookv1alpha1.ZookeeperClusterValidator{Reader: mgr.GetAPIReader(), Client: mgr.GetClient()}).
		Complete(); err != nil {
		logger.Error(err, "unable to create validating webhook")
		os.Exit(1)
	}

	if apiAddr != "" {
		if err := api.Setup(mgr, apiAddr, webhookCertDir, apiAuthDir, watchNamespace); err != nil {
			logger.Error(err, "unable to configure Console API")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		logger.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		logger.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	logger.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		logger.Error(err, "manager exited with error")
		os.Exit(1)
	}
}
