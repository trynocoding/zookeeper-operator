package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientconfig "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/zookeeper-operator/zookeeper-operator/internal/webhookcert"
)

const (
	certNS      = "cert-parity"
	certService = "hook"
	certConfig  = "parity-webhook"
	certRelease = "fixture"
	certSigner  = "keys"
	certServing = "serving"
	certWebhook = "verify.parity.example"
	certHost    = certService + "." + certNS + ".svc"
)

type cliResult struct {
	Status int
	Stdout string
	Stderr string
}

func TestCerttoolParity(t *testing.T) {
	goBin := os.Getenv("ZK_GO_CERTTOOL")
	rustBin := os.Getenv("ZK_RUST_CERTTOOL")
	if goBin == "" && rustBin == "" {
		t.Skip("use migration/scripts/certtool-parity.sh")
	}
	if goBin == "" || rustBin == "" {
		t.Fatal("both certtool binaries are required")
	}
	dir := t.TempDir()
	empty := filepath.Join(dir, "missing-kubeconfig")
	out := filepath.Join(dir, "replacement")
	tests := []struct {
		name   string
		status int
		args   []string
	}{
		{"version", 0, []string{"version"}},
		{"no-args", 1, nil},
		{"unknown", 1, []string{"rotate"}},
		{"version-with-extra", 1, []string{"version", "-h"}},
		{"bootstrap-help", 0, []string{"bootstrap", "--help"}},
		{"inject-help", 0, []string{"inject-ca", "-h"}},
		{"renew-help", 0, []string{"renew", "--help"}},
		{"new-root-help", 0, []string{"new-root", "-help"}},
		{"unknown-flag", 1, []string{"renew", "--does-not-exist"}},
		{"inject-does-not-take-policy", 1, []string{"inject-ca", "--ca-validity-days=5"}},
		{"bootstrap-does-not-take-force", 1, []string{"bootstrap", "--force"}},
		{"bad-flag-syntax", 1, []string{"bootstrap", "---namespace"}},
		{"missing-flag-argument", 1, []string{"new-root", "-out-dir"}},
		{"bool-parse-error", 1, []string{"renew", "-force=invalid"}},
		{"bool-unattached-is-positional", 1, []string{"renew", "-force", "false"}},
		{"int-parse-error", 1, []string{"new-root", "-ca-validity-days=08"}},
		{"int-overflow", 1, []string{"new-root", "-ca-validity-days=99999999999999999999"}},
		{"positional", 1, []string{"new-root", "--", "file"}},
		{"missing-dir", 1, []string{"new-root"}},
		{"namespace-dots", 1, []string{"bootstrap", "-namespace=a.b"}},
		{"namespace-validation", 1, []string{"bootstrap", "-namespace=A0"}},
		{"service-validation", 1, []string{"new-root", "-service=1service"}},
		{"secret-validation", 1, []string{"new-root", "-serving-secret=Bad-Name"}},
		{"webhook-length", 1, []string{"inject-ca", "-webhook=" + strings.Repeat("a", 254)}},
		{"equal-secrets", 1, []string{"bootstrap", "-signing-secret=same", "-serving-secret=same"}},
		{"policy-order", 1, []string{"renew", "--renew-before-days=20", "--serving-validity-days=20"}},
		{"no-client-config", 1, []string{"inject-ca"}},
		{"output-parent-missing", 1, []string{"new-root", "-out-dir=" + out + "/child"}},
	}
	for _, tc := range tests {
		t.Run("cli/"+tc.name, func(t *testing.T) {
			goOutput := runCerttool(t, goBin, empty, tc.args...)
			rustOutput := runCerttool(t, rustBin, empty, tc.args...)
			if goOutput != rustOutput || goOutput.Status != tc.status {
				t.Fatalf("Go %#v\nRust %#v", goOutput, rustOutput)
			}
		})
	}

	t.Run("offline-material", func(t *testing.T) {
		args := []string{"new-root", "--namespace=" + certNS, "--service=" + certService,
			"--ca-validity-days=0x1c84", "--serving-validity-days=1_80", "--renew-before-days=30", "--out-dir=" + out}
		var previous []byte
		for _, bin := range []string{goBin, rustBin} {
			requireCerttool(t, runCerttool(t, bin, empty, args...), "", 0)
			mode, err := os.Stat(out)
			if err != nil || mode.Mode().Perm() != 0o700 {
				t.Fatalf("directory mode: %v, %v", mode, err)
			}
			material := make(map[string][]byte)
			for _, name := range []string{"ca.crt", "ca.key", "tls.crt", "tls.key"} {
				path := filepath.Join(out, name)
				info, err := os.Stat(path)
				if err != nil || info.Mode().Perm() != 0o600 {
					t.Fatalf("file mode: %v, %v", info, err)
				}
				material[name], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			validateMaterial(t, material, 7300, 180)
			if bytes.Equal(previous, material["ca.crt"]) {
				t.Fatal("new-root reused the other process CA")
			}
			previous = material["ca.crt"]
			errOutput := runCerttool(t, bin, empty, args...)
			if errOutput != (cliResult{Status: 1, Stderr: fmt.Sprintf("certtool: mkdir %s: file exists\n", out)}) {
				t.Fatalf("existing output: %#v", errOutput)
			}
			if err := os.RemoveAll(out); err != nil {
				t.Fatal(err)
			}
		}
	})

	var goCases, rustCases map[string]cliResult
	t.Run("go-apiserver", func(t *testing.T) { goCases = certtoolAPI(t, goBin) })
	t.Run("rust-apiserver", func(t *testing.T) { rustCases = certtoolAPI(t, rustBin) })
	t.Run("apiserver-comparison", func(t *testing.T) {
		if len(goCases) == 0 || !reflect.DeepEqual(goCases, rustCases) {
			t.Errorf("process API cases differ")
			for name, want := range goCases {
				if rustCases[name] != want {
					t.Errorf("%s\nGo %#v\nRust %#v", name, want, rustCases[name])
				}
			}
		}
	})
	t.Logf("cli planned=%d, API planned=%d, offline planned=1", len(tests), 19)
}

func runCerttool(t *testing.T, bin, kubeconfig string, args ...string) cliResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig, "KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=",
		"KUBERNETES_MASTER=", "HTTP_PROXY=", "HTTPS_PROXY=", "http_proxy=", "https_proxy=", "TZ=UTC")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	result := cliResult{}
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || ctx.Err() != nil {
			t.Fatalf("running %v: %v\n%s", args, err, stderr.String())
		}
		result.Status = exit.ExitCode()
	}
	result.Stdout, result.Stderr = stdout.String(), stderr.String()
	return result
}

func requireCerttool(t *testing.T, result cliResult, contains string, status int) {
	t.Helper()
	if result.Status != status || !strings.Contains(result.Stderr, contains) || result.Stdout != "" {
		t.Fatalf("expected status %d and diagnostic %q, got %#v", status, contains, result)
	}
}

func validateMaterial(t *testing.T, material map[string][]byte, caDays, leafDays int) {
	t.Helper()
	parse := func(pemData []byte) *x509.Certificate {
		block, rest := pem.Decode(pemData)
		if block == nil || len(bytes.TrimSpace(rest)) != 0 {
			t.Fatal("expected one certificate PEM block")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return cert
	}
	root, leaf := parse(material["ca.crt"]), parse(material["tls.crt"])
	if !root.IsCA || root.MaxPathLen != 0 || !root.MaxPathLenZero || root.KeyUsage != x509.KeyUsageCertSign|x509.KeyUsageCRLSign ||
		root.Subject.CommonName != "ZooKeeper Operator webhook CA for "+certHost || root.CheckSignatureFrom(root) != nil {
		t.Fatal("unexpected signing certificate properties")
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	if _, err := leaf.Verify(x509.VerifyOptions{DNSName: certHost, Roots: roots}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(leaf.DNSNames, []string{certHost}) || leaf.IsCA || !leaf.BasicConstraintsValid ||
		leaf.KeyUsage != x509.KeyUsageDigitalSignature || !reflect.DeepEqual(leaf.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) ||
		leaf.NotBefore.Before(root.NotBefore) || leaf.NotAfter.After(root.NotAfter) {
		t.Fatal("unexpected serving certificate properties")
	}
	for _, pair := range []struct {
		cert, key string
		days      int
		parsed    *x509.Certificate
	}{
		{"ca.crt", "ca.key", caDays, root}, {"tls.crt", "tls.key", leafDays, leaf},
	} {
		keyPEM, _ := pem.Decode(material[pair.key])
		if keyPEM == nil || keyPEM.Type != "PRIVATE KEY" || pair.parsed.SerialNumber.Sign() <= 0 || pair.parsed.SerialNumber.BitLen() > 129 {
			t.Fatal("unexpected PKCS#8 key or serial")
		}
		key, err := tls.X509KeyPair(material[pair.cert], material[pair.key])
		if err != nil {
			t.Fatal(err)
		}
		if private, ok := key.PrivateKey.(*ecdsa.PrivateKey); !ok || private.Curve != elliptic.P256() {
			t.Fatal("expected ECDSA P-256")
		}
		if pair.parsed.NotAfter.Sub(pair.parsed.NotBefore) != time.Duration(pair.days)*24*time.Hour {
			t.Fatal("incorrect validity period")
		}
		now := time.Now()
		age := now.Sub(pair.parsed.NotBefore)
		if age < 4*time.Minute+55*time.Second || age > 6*time.Minute {
			t.Fatalf("unexpected issuance backdate %v", age)
		}
	}
}

var dynamicCertificateLog = regexp.MustCompile(`[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}|[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z`)

func certtoolAPI(t *testing.T, binary string) map[string]cliResult {
	t.Helper()
	ctx := t.Context()
	cluster := &envtest.Environment{
		BinaryAssetsDirectory: os.Getenv("KUBEBUILDER_ASSETS"), UseExistingCluster: ptr.To(false),
	}
	config := certValue(t, cluster.Start)
	t.Cleanup(func() {
		if err := cluster.Stop(); err != nil {
			t.Error(err)
		}
	})
	client := certValue(t, func() (*kubernetes.Clientset, error) { return kubernetes.NewForConfig(config) })
	certValue(t, func() (*corev1.Namespace, error) {
		return client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: certNS}}, metav1.CreateOptions{})
	})
	secrets := client.CoreV1().Secrets(certNS)
	configs := client.AdmissionregistrationV1().ValidatingWebhookConfigurations()
	getSecret := func(name string) *corev1.Secret {
		return certValue(t, func() (*corev1.Secret, error) { return secrets.Get(ctx, name, metav1.GetOptions{}) })
	}
	getConfig := func() *admissionv1.ValidatingWebhookConfiguration {
		return certValue(t, func() (*admissionv1.ValidatingWebhookConfiguration, error) {
			return configs.Get(ctx, certConfig, metav1.GetOptions{})
		})
	}
	changeConfig := func(change func(*admissionv1.ValidatingWebhookConfiguration)) {
		config := getConfig()
		change(config)
		certValue(t, func() (*admissionv1.ValidatingWebhookConfiguration, error) {
			return configs.Update(ctx, config, metav1.UpdateOptions{})
		})
	}

	proxy := &certProxy{}
	transport := certValue(t, func() (http.RoundTripper, error) { return rest.TransportFor(config) })
	upstream := certValue(t, func() (*url.URL, error) { return url.Parse(config.Host) })
	forward := httputil.NewSingleHostReverseProxy(upstream)
	forward.Transport = transport
	forward.ModifyResponse = proxy.record
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := proxy.beforeWrite(r); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(clientconfig.Config{
		Clusters:       map[string]*clientconfig.Cluster{"test": {Server: server.URL}},
		AuthInfos:      map[string]*clientconfig.AuthInfo{"test": {}},
		Contexts:       map[string]*clientconfig.Context{"test": {Cluster: "test", AuthInfo: "test"}},
		CurrentContext: "test",
	}, path); err != nil {
		t.Fatal(err)
	}
	common := []string{"--namespace=" + certNS, "--service=" + certService, "--signing-secret=" + certSigner,
		"--serving-secret=" + certServing, "--configuration=" + certConfig, "--webhook=" + certWebhook,
		"--release=" + certRelease}
	policy := []string{"--ca-validity-days=7300", "--serving-validity-days=180", "--renew-before-days=30"}
	results := map[string]cliResult{}
	run := func(label, mode, message string, status int, extra ...string) {
		t.Helper()
		args := append([]string{mode}, common...)
		if mode != "inject-ca" {
			args = append(args, policy...)
		}
		args = append(args, extra...)
		result := runCerttool(t, binary, path, args...)
		requireCerttool(t, result, message, status)
		result.Stderr = dynamicCertificateLog.ReplaceAllString(result.Stderr, "<time>")
		results[label] = result
		t.Logf("%s exit=%d %s", label, result.Status, strings.TrimSpace(result.Stderr))
	}
	expectNoWrites := func(label, mode, message string, status int, extra ...string) {
		t.Helper()
		proxy.takeWrites()
		run(label, mode, message, status, extra...)
		if writes := proxy.takeWrites(); len(writes) != 0 {
			t.Fatalf("%s unexpectedly wrote via API: %v", label, writes)
		}
	}

	expectNoWrites("missing-configuration", "inject-ca", "webhook configuration is missing", 1)
	expectNoWrites("renew-without-configuration", "renew", "caBundle is missing", 1)
	run("clean-bootstrap", "bootstrap", "issued under the existing CA", 0)
	signer, first := getSecret(certSigner), getSecret(certServing)
	checkCertSecrets(t, signer, first)
	expectNoWrites("bootstrap-reuse", "bootstrap", "reusing webhook certificate", 0)
	annotations := map[string]string{"meta.helm.sh/release-name": certRelease, "meta.helm.sh/release-namespace": certNS}
	webhook := admissionv1.ValidatingWebhook{
		Name: certWebhook, SideEffects: ptr.To(admissionv1.SideEffectClassNone),
		AdmissionReviewVersions: []string{"v1"}, ClientConfig: admissionv1.WebhookClientConfig{
			Service: &admissionv1.ServiceReference{Namespace: certNS, Name: certService, Path: ptr.To("/validate")},
		},
	}
	other := *webhook.DeepCopy()
	other.Name = "other.parity.example"
	certValue(t, func() (*admissionv1.ValidatingWebhookConfiguration, error) {
		return configs.Create(ctx, &admissionv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: certConfig, Annotations: annotations}, Webhooks: []admissionv1.ValidatingWebhook{other, webhook},
		}, metav1.CreateOptions{})
	})
	expectNoWrites("renew-empty-trust", "renew", "caBundle is missing", 1)
	proxy.arm("PATCH", certConfig, func() error {
		config, err := configs.Get(ctx, certConfig, metav1.GetOptions{})
		if err != nil {
			return err
		}
		config.Annotations["fixture.example/concurrent"] = "config-write"
		_, err = configs.Update(ctx, config, metav1.UpdateOptions{})
		return err
	})
	run("inject-stale", "inject-ca", "", 1)
	if trace := proxy.takeWrites(); !reflect.DeepEqual(trace, []int{422}) || len(getConfig().Webhooks[1].ClientConfig.CABundle) != 0 {
		t.Fatalf("resourceVersion test must reject with 422 and preserve trust, got %v", trace)
	}
	caFile := filepath.Join(filepath.Dir(path), "public-ca.pem")
	if err := os.WriteFile(caFile, signer.Data["ca.crt"], 0o600); err != nil {
		t.Fatal(err)
	}
	run("inject-file", "inject-ca", "webhook CA injected", 0, "--ca-file="+caFile)
	getTrust := func() []byte {
		t.Helper()
		config := getConfig()
		if len(config.Webhooks[0].ClientConfig.CABundle) != 0 {
			t.Fatal("modified unrelated Webhook entry")
		}
		return config.Webhooks[1].ClientConfig.CABundle
	}
	ca := signer.Data["ca.crt"]
	if !bytes.Equal(getTrust(), ca) {
		t.Fatal("unexpected CA in live webhook")
	}
	expectNoWrites("inject-reuse", "inject-ca", "", 0)
	expectNoWrites("renew-healthy", "renew", "reusing webhook certificate", 0)

	proxy.arm("PUT", certServing, func() error {
		serving, err := secrets.Get(ctx, certServing, metav1.GetOptions{})
		if err != nil {
			return err
		}
		serving.Annotations["fixture.example/concurrent"] = "serving-write"
		serving.Data["custom"] = []byte("preserve")
		_, err = secrets.Update(ctx, serving, metav1.UpdateOptions{})
		return err
	})
	run("renew-conflict", "renew", "issued under the existing CA", 0, "--force")
	if trace := proxy.takeWrites(); !reflect.DeepEqual(trace, []int{409, 200}) {
		t.Fatalf("expected conflicting and fresh PUT, got %v", trace)
	}
	renewed := getSecret(certServing)
	checkCertSecrets(t, signer, renewed)
	if renewed.UID != first.UID || renewed.Annotations["fixture.example/concurrent"] != "serving-write" ||
		string(renewed.Data["custom"]) != "preserve" || bytes.Equal(renewed.Data["tls.crt"], first.Data["tls.crt"]) ||
		bytes.Equal(renewed.Data["tls.key"], first.Data["tls.key"]) || !bytes.Equal(getTrust(), ca) {
		t.Fatal("renewal failed to replace only the serving pair with the same CA")
	}
	otherCA := certValue(t, func() (map[string][]byte, error) {
		options := webhookcert.Options{Namespace: certNS, Service: certService, Policy: webhookcert.DefaultPolicy()}
		return options.NewRootMaterial(time.Now())
	})["ca.crt"]
	writeTrust := func(bundle []byte) {
		changeConfig(func(config *admissionv1.ValidatingWebhookConfiguration) {
			config.Webhooks[1].ClientConfig.CABundle = bundle
		})
	}
	dual := append(bytes.Clone(otherCA), ca...)
	writeTrust(dual)
	expectNoWrites("inject-dual-trust", "inject-ca", "", 0)
	run("renew-dual-trust", "renew", "issued under the existing CA", 0, "--force=true")
	if !bytes.Equal(getTrust(), dual) {
		t.Fatal("dual bundle was rewritten")
	}
	checkCertSecrets(t, signer, getSecret(certServing))

	expectNoWrites("foreign-release", "bootstrap", "does not belong to Helm release", 1, "--release=elsewhere")
	changeConfig(func(config *admissionv1.ValidatingWebhookConfiguration) {
		config.Webhooks[1].ClientConfig.Service.Name = "other"
	})
	expectNoWrites("wrong-service", "inject-ca", "Service identity is immutable", 1)
	changeConfig(func(config *admissionv1.ValidatingWebhookConfiguration) {
		config.Webhooks[1].ClientConfig.Service.Name = certService
	})
	writeTrust(otherCA)
	expectNoWrites("wrong-trust", "renew", "caBundle does not contain the signing CA", 1, "--force")
	writeTrust(append([]byte("-----BEGIN CERTIFICATE-----\ninvalid PEM\n"), ca...))
	expectNoWrites("malformed-trust", "bootstrap", "invalid PEM certificate boundary", 1)
	writeTrust(ca)
	if err := secrets.Delete(ctx, certServing, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	expectNoWrites("renew-missing-serving", "renew", "requires both", 1, "--force")
	if _, err := secrets.Get(ctx, certServing, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("missing Secret got %v", err)
	}
	run("bootstrap-repair-serving", "bootstrap", "issued under the existing CA", 0)
	checkCertSecrets(t, signer, getSecret(certServing))
	if err := secrets.Delete(ctx, certSigner, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	expectNoWrites("bootstrap-missing-signer", "bootstrap", "restore it instead", 1)
	if !bytes.Equal(getTrust(), ca) {
		t.Fatal("original caBundle is absent")
	}
	if len(results) != 19 {
		t.Fatalf("expected 19 API cases, got %d", len(results))
	}
	t.Log("API server writes proven: stale injection=422 and retry after 409 on a real Secret PUT")
	return results
}

func certValue[T any](t *testing.T, action func() (T, error)) T {
	t.Helper()
	value, err := action()
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func checkCertSecrets(t *testing.T, signer, serving *corev1.Secret) {
	t.Helper()
	if signer.Type != corev1.SecretTypeOpaque || serving.Type != corev1.SecretTypeTLS || serving.Data["ca.key"] != nil ||
		!bytes.Equal(signer.Data["ca.crt"], serving.Data["ca.crt"]) {
		t.Fatal("unexpected signer or serving Secret")
	}
	for _, secret := range []*corev1.Secret{signer, serving} {
		if secret.Labels["app.kubernetes.io/component"] != "webhook-certificate" ||
			secret.Labels["app.kubernetes.io/instance"] != certRelease ||
			secret.Annotations["meta.helm.sh/release-name"] != certRelease ||
			secret.Annotations["meta.helm.sh/release-namespace"] != certNS {
			t.Fatal("unexpected Helm Secret ownership")
		}
	}
	material := map[string][]byte{
		"ca.crt": signer.Data["ca.crt"], "ca.key": signer.Data["ca.key"],
		"tls.crt": serving.Data["tls.crt"], "tls.key": serving.Data["tls.key"],
	}
	validateMaterial(t, material, 7300, 180)
}

type certProxy struct {
	mu     sync.Mutex
	writes []int
	method string
	name   string
	inject func() error
}

func (p *certProxy) arm(method, name string, fault func() error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.writes, p.method, p.name, p.inject = nil, method, name, fault
}

func (p *certProxy) beforeWrite(r *http.Request) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inject == nil || r.Method != p.method || !strings.HasSuffix(r.URL.Path, "/"+p.name) {
		return nil
	}
	fault := p.inject
	p.inject = nil
	return fault()
}

func (p *certProxy) record(response *http.Response) error {
	if method := response.Request.Method; method != "GET" && method != "HEAD" {
		p.mu.Lock()
		p.writes = append(p.writes, response.StatusCode)
		p.mu.Unlock()
	}
	return nil
}

func (p *certProxy) takeWrites() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	writes := p.writes
	p.writes = nil
	return writes
}
