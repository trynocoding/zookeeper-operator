package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	clientconfig "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	zkv1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

const managerPath = "/validate-zookeeper-operator-io-v1alpha1-zookeepercluster"

type managerCase struct {
	name, operation, media string
	code                   int
	body, old              map[string]any
}

func TestManagerParity(t *testing.T) {
	goBin, rustBin, certBin := os.Getenv("ZK_GO_MANAGER"), os.Getenv("ZK_RUST_MANAGER"), os.Getenv("ZK_GO_CERTTOOL")
	if goBin == "" && rustBin == "" {
		t.Skip("use migration/scripts/manager-parity.sh")
	}
	if goBin == "" || rustBin == "" || certBin == "" {
		t.Fatal("both manager binaries and the Go certtool are required")
	}
	certs := filepath.Join(t.TempDir(), "pki")
	out := runCerttool(t, certBin, "", "new-root", "--namespace="+certNS, "--service="+certService, "--out-dir="+certs)
	if out.Status != 0 {
		t.Fatalf("serving fixtures: %+v", out)
	}

	cli := [][]string{
		{"--help"}, {"-h"}, {"---leader-elect"}, {"--leader-elect=no"}, {"--kubeconfig"},
		{"--webhook-port=08"}, {"--webhook-port=9999999999999999999999999"},
		{"--zap-encoder=XML"}, {"--zap-log-level=0"}, {"--zap-stacktrace-level=debug"},
		{"--zap-time-encoding=invalid"}, {"--version"},
	}
	for _, args := range cli {
		t.Run("cli/"+args[0], func(t *testing.T) {
			goResult := runCerttool(t, goBin, "", args...)
			rustResult := runCerttool(t, rustBin, "", args...)
			goResult.Stderr = strings.ReplaceAll(goResult.Stderr, goBin, "/manager")
			rustResult.Stderr = strings.ReplaceAll(rustResult.Stderr, rustBin, "/manager")
			if goResult != rustResult {
				t.Fatalf("Go %+v\nRust %+v", goResult, rustResult)
			}
		})
	}
	var goResult, rustResult map[string]any
	t.Run("go", func(t *testing.T) { goResult = exerciseManager(t, goBin, certs, "go.families") })
	t.Run("rust", func(t *testing.T) { rustResult = exerciseManager(t, rustBin, certs, "rust.families") })
	t.Run("compare", func(t *testing.T) {
		if len(goResult) != 52 || len(rustResult) != 52 {
			t.Fatalf("expected 52 observations per process, Go %d, Rust %d", len(goResult), len(rustResult))
		}
		for key, expected := range goResult {
			t.Run(key, func(t *testing.T) {
				if actual := rustResult[key]; !reflect.DeepEqual(expected, actual) {
					t.Fatalf("Go %s\nRust %s", managerJSON(t, expected), managerJSON(t, actual))
				}
			})
		}
		t.Logf("CLI planned=%d runtime planned=%d", len(cli), len(goResult))
	})
}

func freeManagerPort(t *testing.T) string {
	t.Helper()
	listener := certValue(t, func() (net.Listener, error) { return net.Listen("tcp4", "127.0.0.1:0") })
	port := fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

func exerciseManager(t *testing.T, bin, certs, metricFile string) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	env := &envtest.Environment{
		BinaryAssetsDirectory: os.Getenv("KUBEBUILDER_ASSETS"), UseExistingCluster: ptr.To(false),
		CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true,
	}
	config := certValue(t, env.Start)
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	kubeconfig := filepath.Join(t.TempDir(), "config")
	cluster := &clientconfig.Cluster{Server: config.Host, CertificateAuthorityData: config.CAData}
	user := &clientconfig.AuthInfo{ClientCertificateData: config.CertData, ClientKeyData: config.KeyData}
	cfg := clientconfig.Config{
		Clusters:       map[string]*clientconfig.Cluster{"fixture": cluster},
		AuthInfos:      map[string]*clientconfig.AuthInfo{"admin": user},
		Contexts:       map[string]*clientconfig.Context{"fixture": {Cluster: "fixture", AuthInfo: "admin"}},
		CurrentContext: "fixture",
	}
	if err := clientcmd.WriteToFile(cfg, kubeconfig); err != nil {
		t.Fatal(err)
	}
	webhook, probe, metrics := freeManagerPort(t), freeManagerPort(t), freeManagerPort(t)
	logfile, err := os.Create(filepath.Join(t.TempDir(), "manager.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logfile.Close()
	process := exec.Command(bin, "--kubeconfig="+kubeconfig, "--leader-elect=false", "--watch-namespace=default",
		"--webhook-cert-dir="+certs, "--webhook-port="+webhook, "--health-probe-bind-address=127.0.0.1:"+probe,
		"--metrics-bind-address=127.0.0.1:"+metrics)
	process.Stdout, process.Stderr = logfile, logfile
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- process.Wait() }()
	defer func() {
		_ = process.Process.Kill()
		if t.Failed() {
			log, _ := os.ReadFile(logfile.Name())
			if len(log) > 4500 {
				log = log[len(log)-4500:]
			}
			t.Logf("manager output:\n%s", log)
		}
	}()
	clientHTTP := &http.Client{Timeout: 2 * time.Second}
	waitManager(t, ctx, "health and readiness", func() bool {
		resp, err := clientHTTP.Get("http://127.0.0.1:" + probe + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == 200
	})
	out := map[string]any{}
	for _, path := range []string{"/healthz", "/healthz/healthz", "/readyz", "/readyz/webhook", "/readyz?verbose", "/healthz?verbose&exclude=healthz"} {
		code, body := managerHTTP(t, clientHTTP, "GET", "http://127.0.0.1:"+probe+path, "", nil)
		if code != 200 {
			t.Fatalf("probe %s returned %d", path, code)
		}
		out["probe"+path] = body
	}

	_, payload := managerHTTP(t, clientHTTP, "GET", "http://127.0.0.1:"+metrics+"/metrics", "", nil)
	for _, pair := range []struct{ name, file string }{
		{"zookeeper_operator_webhook_ca_not_after_timestamp_seconds", "ca.crt"},
		{"zookeeper_operator_webhook_serving_cert_not_after_timestamp_seconds", "tls.crt"},
	} {
		material, err := os.ReadFile(filepath.Join(certs, pair.file))
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode(material)
		if block == nil {
			t.Fatal("missing certificate PEM")
		}
		expiry := certValue(t, func() (*x509.Certificate, error) { return x509.ParseCertificate(block.Bytes) }).NotAfter.Unix()
		var found float64
		for _, line := range strings.Split(payload, "\n") {
			if strings.HasPrefix(line, pair.name+" ") {
				if _, err := fmt.Sscan(strings.TrimPrefix(line, pair.name+" "), &found); err != nil {
					t.Fatal(err)
				}
			}
		}
		if found != float64(expiry) {
			t.Fatalf("%s = %v, want %d", pair.name, found, expiry)
		}
		out[pair.name] = expiry
	}

	root := x509.NewCertPool()
	ca, err := os.ReadFile(filepath.Join(certs, "ca.crt"))
	if err != nil || !root.AppendCertsFromPEM(ca) {
		t.Fatal("invalid test CA", err)
	}
	tlsClient := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{ServerName: certHost, RootCAs: root, MinVersion: tls.VersionTLS12},
	}}
	for _, tc := range managerCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			request := map[string]any{"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "request": map[string]any{
				"uid": "fixture-uid", "operation": tc.operation, "object": tc.body, "oldObject": tc.old,
			}}
			var body []byte
			if tc.operation != "EMPTY" {
				body = managerJSON(t, request)
			}
			code, payload := managerHTTP(t, tlsClient, "POST", "https://127.0.0.1:"+webhook+managerPath, tc.media, body)
			if code != 200 {
				t.Fatalf("HTTP code %d", code)
			}
			var result struct {
				Response struct {
					UID     string `json:"uid"`
					Allowed bool   `json:"allowed"`
					Status  struct {
						Code int `json:"code"`
					} `json:"status"`
				} `json:"response"`
			}
			if err := json.Unmarshal([]byte(payload), &result); err != nil {
				t.Fatal(err)
			}
			if result.Response.Status.Code != tc.code || result.Response.Allowed != (tc.code == 200) {
				t.Fatalf("code %d, want %d: %s", result.Response.Status.Code, tc.code, payload)
			}
			if tc.media == "application/json" && tc.operation != "EMPTY" && result.Response.UID != "fixture-uid" {
				t.Fatalf("UID not echoed: %s", payload)
			}
			var normalized any
			if err := json.Unmarshal([]byte(payload), &normalized); err != nil {
				t.Fatal(err)
			}
			out["admission/"+tc.name] = normalized
		})
	}

	apiScheme := runtime.NewScheme()
	if err := scheme.AddToScheme(apiScheme); err != nil {
		t.Fatal(err)
	}
	if err := zkv1.AddToScheme(apiScheme); err != nil {
		t.Fatal(err)
	}
	api := certValue(t, func() (client.Client, error) { return client.New(config, client.Options{Scheme: apiScheme}) })
	if err := api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "outside"}}); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"default", "outside"} {
		object := &zkv1.ZookeeperCluster{ObjectMeta: metav1.ObjectMeta{Name: "paused", Namespace: ns}}
		object.Spec.Operation.Paused = true
		if err := api.Create(ctx, object); err != nil {
			t.Fatal(err)
		}
	}
	key := types.NamespacedName{Name: "paused", Namespace: "default"}
	observed := &zkv1.ZookeeperCluster{}
	waitManager(t, ctx, "paused status", func() bool {
		if err := api.Get(ctx, key, observed); err != nil {
			return false
		}
		return len(observed.Finalizers) == 1 && len(observed.Status.Conditions) == 1
	})
	condition := observed.Status.Conditions[0]
	out["paused"] = []any{observed.Finalizers, condition.Type, condition.Reason, condition.Message, condition.Status, condition.ObservedGeneration}
	if err := api.Get(ctx, types.NamespacedName{Name: "paused", Namespace: "outside"}, observed); err != nil {
		t.Fatal(err)
	}
	out["outside-scope"] = len(observed.Finalizers) == 0 && len(observed.Status.Conditions) == 0

	active := &zkv1.ZookeeperCluster{ObjectMeta: metav1.ObjectMeta{Name: "fresh", Namespace: "default"}}
	active.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	if err := api.Create(ctx, active); err != nil {
		t.Fatal(err)
	}
	activeKey := client.ObjectKeyFromObject(active)
	sts := &appsv1.StatefulSet{}
	waitManager(t, ctx, "fresh workload and status", func() bool {
		if err := api.Get(ctx, activeKey, sts); err != nil {
			return false
		}
		if err := api.Get(ctx, activeKey, active); err != nil {
			return false
		}
		return active.Status.Operation.Phase != ""
	})
	owner := metav1.GetControllerOf(sts)
	out["fresh"] = []any{owner != nil && owner.UID == active.UID, *sts.Spec.Replicas, active.Status.ObservedGeneration,
		sts.Spec.UpdateStrategy.Type, active.Status.Operation.Phase}
	if err := api.Delete(ctx, active); err != nil {
		t.Fatal(err)
	}
	waitManager(t, ctx, "foreground StatefulSet deletion", func() bool {
		if err := api.Get(ctx, activeKey, sts); err != nil {
			return false
		}
		return sts.DeletionTimestamp != nil
	})
	if err := api.Get(ctx, activeKey, active); err != nil {
		t.Fatal(err)
	}
	out["foreground"] = len(active.Finalizers) == 1 && len(sts.Finalizers) == 1 && sts.Finalizers[0] == "foregroundDeletion"
	// envtest has no garbage collection controller. Acknowledge the foreground
	// deletion only after observing the API state that triggers the wait.
	sts.Finalizers = nil
	if err := api.Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	waitManager(t, ctx, "finalization", func() bool {
		return apierrors.IsNotFound(api.Get(ctx, activeKey, active))
	})
	out["finalized"] = true

	_, payload = managerHTTP(t, clientHTTP, "GET", "http://127.0.0.1:"+metrics+"/metrics", "", nil)
	if dir := os.Getenv("ZK_MANAGER_METRIC_DIR"); dir != "" {
		var inventory bytes.Buffer
		for _, line := range strings.Split(payload, "\n") {
			if family, ok := strings.CutPrefix(line, "# TYPE "); ok {
				fmt.Fprintln(&inventory, family)
			}
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, metricFile), inventory.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	apiURL := certValue(t, func() (*url.URL, error) { return url.Parse(config.Host) })
	admissionLabels := fmt.Sprintf("{code=\"200\",webhook=%q}", managerPath)
	webhookLabels := fmt.Sprintf("{webhook=%q}", managerPath)
	controllerLabels := "{controller=\"zookeepercluster\"}"
	started := map[string]string{
		"process":           "process_cpu_seconds_total",
		"reconcile-worker":  "controller_runtime_max_concurrent_reconciles" + controllerLabels,
		"reconcile-samples": "controller_runtime_reconcile_time_seconds_count" + controllerLabels,
		"reconcile-success": "controller_runtime_reconcile_total{controller=\"zookeepercluster\",result=\"success\"}",
		"rest-get":          fmt.Sprintf("rest_client_requests_total{code=\"200\",host=%q,method=\"GET\"}", apiURL.Host),
	}
	for key, metric := range started {
		value := managerMetric(t, payload, metric)
		if value <= 0 && key != "process" {
			t.Fatalf("expected updates for %s, got %v", metric, value)
		}
		out["metrics/"+key] = true
	}
	for key, metric := range map[string]string{
		"webhook-http-200":  "controller_runtime_webhook_requests_total" + admissionLabels,
		"webhook-samples":   "controller_runtime_webhook_latency_seconds_count" + webhookLabels,
		"webhook-in-flight": "controller_runtime_webhook_requests_in_flight" + webhookLabels,
	} {
		out["metrics/"+key] = managerMetric(t, payload, metric)
	}

	if err := process.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatal(err)
		}
		out["sigterm"] = "exit 0"
	case <-time.After(12 * time.Second):
		t.Fatal("manager did not stop on SIGTERM")
	}
	return out
}

func managerJSON(t *testing.T, value any) []byte {
	t.Helper()
	return certValue(t, func() ([]byte, error) { return json.Marshal(value) })
}

func managerMetric(t *testing.T, payload, sample string) float64 {
	t.Helper()
	prefix := sample + " "
	for _, line := range strings.Split(payload, "\n") {
		if strings.HasPrefix(line, prefix) {
			var value float64
			if _, err := fmt.Sscan(strings.TrimPrefix(line, prefix), &value); err != nil {
				t.Fatal(err)
			}
			return value
		}
	}
	t.Fatalf("metrics response is missing %s", sample)
	return 0
}

func managerHTTP(t *testing.T, client *http.Client, method, url, media string, body []byte) (int, string) {
	t.Helper()
	req := certValue(t, func() (*http.Request, error) {
		return http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(body))
	})
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	resp := certValue(t, func() (*http.Response, error) { return client.Do(req) })
	defer resp.Body.Close()
	value := certValue(t, func() ([]byte, error) { return io.ReadAll(resp.Body) })
	return resp.StatusCode, string(value)
}

func waitManager(t *testing.T, ctx context.Context, description string, condition func() bool) {
	t.Helper()
	for !condition() {
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", description, ctx.Err())
		}
	}
}

func managerCases(t *testing.T) []managerCase {
	t.Helper()
	object := func(name, fields string) map[string]any {
		var value map[string]any
		raw := fmt.Sprintf(`{"apiVersion":"zookeeper.operator.io/v1alpha1","kind":"ZookeeperCluster","metadata":{"name":%q},"spec":{"replicas":3,"config":{"adminServer":{"port":8080},"metrics":{"port":7000}}%s}}`, name, fields)
		if err := json.Unmarshal([]byte(raw), &value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	base := object("zk", "")
	configValue := func(config string) map[string]any {
		object := object("zk", "")
		var parsed map[string]any
		if err := json.Unmarshal([]byte(config), &parsed); err != nil {
			t.Fatal(err)
		}
		for key, val := range parsed {
			object["spec"].(map[string]any)["config"].(map[string]any)[key] = val
		}
		return object
	}
	create := func(name string, code int, value map[string]any) managerCase {
		return managerCase{name, "CREATE", "application/json", code, value, nil}
	}
	update := func(name string, code int, old, new map[string]any) managerCase {
		return managerCase{name, "UPDATE", "application/json", code, new, old}
	}
	return []managerCase{
		create("valid", 200, base),
		create("long-name", 422, object(strings.Repeat("a", 55), "")),
		create("dns1035-name", 422, object("1.zk", "")),
		create("pull-secret-name", 422, object("zk", `,"imagePullSecrets":[{"name":"Bad"}]`)),
		create("tls-secret-name", 422, object("zk", `,"clientTLS":{"secretName":"Bad"}`)),
		create("auth-secret-name", 422, object("zk", `,"clientAuth":{"usersSecretName":"Bad"}`)),
		create("admin-conflict", 422, configValue(`{"adminServer":{"port":2181}}`)),
		create("metrics-conflict", 422, configValue(`{"metrics":{"port":2888}}`)),
		create("same-listener", 422, configValue(`{"metrics":{"port":8080}}`)),
		create("disabled-metrics", 200, configValue(`{"metrics":{"enabled":false,"port":8080}}`)),
		create("reserved-extra", 422, configValue(`{"extra":{"clientPort":"12181"}}`)),
		create("invalid-four-letter-word", 422, configValue(`{"fourLetterWordWhitelist":["Srvr"]}`)),
		create("invalid-purge", 422, configValue(`{"autopurge":{"purgeInterval":"15m"}}`)),
		create("jvm-whitespace", 422, object("zk", `,"jvm":{"extraOptions":["-Dhidden=a b"]}`)),
		create("metrics-integration", 422, object("zk", `,"observability":{"metrics":{"serviceMonitor":true}}`)),
		create("pause-and-stop", 422, object("zk", `,"operation":{"paused":true,"stopped":true}`)),
		create("ephemeral-stop", 422, object("zk", `,"operation":{"stopped":true},"storage":{"data":{"ephemeral":true}}`)),
		create("admin-service", 422, object("zk", `,"services":{"admin":{"type":"LoadBalancer"}}`)),
		update("immutable-tls", 422, base, object("zk", `,"clientTLS":{"secretName":"valid"}`)),
		update("immutable-auth", 422, base, object("zk", `,"clientAuth":{"usersSecretName":"valid"}`)),
		update("immutable-data-layout", 422, object("zk", `,"storage":{"data":{"size":"1Gi"}}`), object("zk", `,"storage":{"data":{"size":"2Gi"}}`)),
		update("equivalent-data-size", 200, object("zk", `,"storage":{"data":{"size":"1Gi"}}`), object("zk", `,"storage":{"data":{"size":"1073741824"}}`)),
		update("immutable-data-class", 422, base, object("zk", `,"storage":{"data":{"storageClassName":"fast"}}`)),
		update("immutable-log-layout", 422, base, object("zk", `,"storage":{"transactionLog":{"size":"1Gi"}}`)),
		update("unchanged-invalid-spec", 200, object("zk", `,"operation":{"paused":true,"stopped":true}`), object("zk", `,"operation":{"paused":true,"stopped":true}`)),
		{"delete", "DELETE", "application/json", 200, nil, base},
		{"connect", "CONNECT", "application/json", 200, nil, nil},
		{"unknown-operation", "ABORT", "application/json", 400, nil, nil},
		{"wrong-media", "CREATE", "application/json; charset=utf-8", 400, base, nil},
		{"empty", "EMPTY", "application/json", 400, nil, nil},
	}
}
