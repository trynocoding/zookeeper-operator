package chart

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	appsv1 "k8s.io/api/apps/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/zookeeper-operator/zookeeper-operator/internal/webhookcert"
)

const chartPath = "../../charts/zookeeper-operator"

func TestGeneratedChartFiles(t *testing.T) {
	const crdSource = "../../config/crd/bases"
	files := map[string]string{
		"generated/webhook.yaml":      "../../config/webhook/manifests.yaml",
		"generated/manager-role.yaml": "../../config/rbac/role.yaml",
	}
	sourceEntries, err := os.ReadDir(crdSource)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range sourceEntries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".yaml" {
			files["crds/"+entry.Name()] = filepath.Join(crdSource, entry.Name())
		}
	}
	chartEntries, err := os.ReadDir(chartPath + "/crds")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range chartEntries {
		if dest := "crds/" + entry.Name(); files[dest] == "" {
			t.Errorf("unexpected generated file %s (run make chart-sync)", dest)
		}
	}
	for dest, src := range files {
		want, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(chartPath + "/" + dest)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s is out of sync with %s (run make chart-sync): %v", dest, src, err)
		}
	}
}

func renderResult(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	if os.Getenv("ZK_TEST_HELM") == "" {
		t.Skip("run make test-helm to render with Helm")
	}
	base := []string{"template", "customer-release", chartPath, "--namespace", "customer-system", "--kube-version", "1.35.0"}
	return exec.CommandContext(t.Context(), "helm", append(base, args...)...).CombinedOutput()
}

func render(t *testing.T, args ...string) []byte {
	t.Helper()
	output, err := renderResult(t, args...)
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, output)
	}
	return output
}

func TestImagePullSecretsReachEveryPodTemplate(t *testing.T) {
	output := render(t, "--set", "imagePullSecrets[0].name=customer-registry")
	dec := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
	pods := 0
	for {
		var obj struct {
			Kind string
			Spec struct {
				Template    corev1.PodTemplateSpec
				JobTemplate struct {
					Spec struct{ Template corev1.PodTemplateSpec }
				}
			}
		}
		if err := dec.Decode(&obj); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		var spec corev1.PodSpec
		switch obj.Kind {
		case "Job", "Deployment":
			spec = obj.Spec.Template.Spec
		case "CronJob":
			spec = obj.Spec.JobTemplate.Spec.Template.Spec
		default:
			continue
		}
		pods++
		if len(spec.ImagePullSecrets) != 1 || spec.ImagePullSecrets[0].Name != "customer-registry" {
			t.Errorf("%s pod template did not receive the registry credentials", obj.Kind)
		}
	}
	if pods != 4 {
		t.Fatalf("got %d pod templates, want manager, bootstrap, inject and renew", pods)
	}
}

func TestRenderedCertificatePolicy(t *testing.T) {
	check := func(output []byte, p webhookcert.Policy) {
		t.Helper()
		for _, flag := range []string{
			fmt.Sprintf("--ca-validity-days=%d\n", p.CAValidityDays),
			fmt.Sprintf("--serving-validity-days=%d\n", p.ServingValidityDays),
			fmt.Sprintf("--renew-before-days=%d\n", p.RenewBeforeDays),
		} {
			if got := bytes.Count(output, []byte(flag)); got != 2 {
				t.Errorf("flag %q rendered %d times; want once in bootstrap and once in renewal", strings.TrimSpace(flag), got)
			}
		}
	}
	check(render(t), webhookcert.DefaultPolicy())
	check(render(t, "--set", "webhook.certificates.caValidityDays=3650,webhook.certificates.servingValidityDays=365,webhook.renewal.renewBeforeDays=30"),
		webhookcert.Policy{CAValidityDays: 3650, ServingValidityDays: 365, RenewBeforeDays: 30})
}

func TestInvalidWebhookValuesFailRendering(t *testing.T) {
	for _, tc := range []struct{ args, errorText string }{
		{"webhook.renewal.renewBeforeDays=3650", "webhook certificate policy requires"},
		{"webhook.certificates.servingValidityDays=36500", "webhook certificate policy requires"},
		{"webhook.certificates.caValidityDays=100001", "caValidityDays"},
		{"webhook.renewal.renewBeforeDays=0", "renewBeforeDays"},
		{"webhook.certificates.servingValidityDays=1.5", "servingValidityDays"},
		{"webhook.renewal.schedule=123", "schedule"},
		{"webhook.renewal.suspend=123", "suspend"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			out, err := renderResult(t, "--set", tc.args)
			if err == nil || !bytes.Contains(out, []byte(tc.errorText)) {
				t.Fatalf("expected values validation error %q; got %v\n%s", tc.errorText, err, out)
			}
		})
	}
}

func TestRenderedWebhookMatchesGeneratedRules(t *testing.T) {
	output := render(t, "--show-only", "templates/webhook.yaml", "--set", "watchNamespace=tenant-a")
	var rendered, source admissionv1.ValidatingWebhookConfiguration
	manifest, err := os.ReadFile("../../config/webhook/manifests.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(manifest, &source); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(output, &rendered); err != nil {
		t.Fatal(err)
	}
	if len(rendered.Webhooks) != len(source.Webhooks) || len(source.Webhooks) == 0 {
		t.Fatal("incorrect number of admission rules")
	}
	for i, webhook := range rendered.Webhooks {
		if webhook.ClientConfig.Service == nil || webhook.ClientConfig.Service.Namespace != "customer-system" || !strings.HasPrefix(webhook.ClientConfig.Service.Name, "zk-customer-release-") || len(webhook.ClientConfig.CABundle) > 0 {
			t.Fatalf("unexpected client config: %+v", webhook.ClientConfig)
		}
		source.Webhooks[i].NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "tenant-a"}}
		source.Webhooks[i].ClientConfig.Service.Name = webhook.ClientConfig.Service.Name
		source.Webhooks[i].ClientConfig.Service.Namespace = webhook.ClientConfig.Service.Namespace
	}
	if !reflect.DeepEqual(rendered.Webhooks, source.Webhooks) {
		t.Fatal("the Helm Chart changes the generated Webhook configuration outside the Service identity and namespace scope")
	}
}

// Decode the resource of interest without matching fields in unrelated workloads.
func renderedObject[T any](t *testing.T, output []byte, kind string) *T {
	t.Helper()
	dec := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
	var result *T
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err == io.EOF {
			return result
		} else if err != nil {
			t.Fatal(err)
		}
		if len(raw) == 0 {
			continue
		}
		var header metav1.TypeMeta
		if err := json.Unmarshal(raw, &header); err != nil {
			t.Fatal(err)
		}
		if header.Kind != kind {
			continue
		}
		if result != nil {
			t.Fatalf("multiple %s resources", kind)
		}
		result = new(T)
		if err := json.Unmarshal(raw, result); err != nil {
			t.Fatal(err)
		}
	}
}

func TestManagerHA(t *testing.T) {
	if out, err := renderResult(t, "--set", "highAvailability=true"); err == nil || !bytes.Contains(out, []byte("highAvailability requires replicaCount >= 2")) {
		t.Fatalf("expected replica guard, got %v: %s", err, out)
	}
	defaults := render(t)
	d := renderedObject[appsv1.Deployment](t, defaults, "Deployment")
	if d == nil || d.Spec.Replicas == nil || *d.Spec.Replicas != 1 || d.Spec.Strategy.RollingUpdate != nil || d.Spec.Template.Spec.Affinity != nil || renderedObject[policyv1.PodDisruptionBudget](t, defaults, "PodDisruptionBudget") != nil {
		t.Fatal("unexpected HA settings on the default manager")
	}
	output := render(t, "--set", "highAvailability=true,replicaCount=2")
	d = renderedObject[appsv1.Deployment](t, output, "Deployment")
	pdb := renderedObject[policyv1.PodDisruptionBudget](t, output, "PodDisruptionBudget")
	if d == nil || d.Spec.Replicas == nil || *d.Spec.Replicas != 2 || pdb == nil || pdb.Namespace != d.Namespace || pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.String() != "1" {
		t.Fatal("missing HA manager or invalid disruption budget")
	}
	rolling := d.Spec.Strategy.RollingUpdate
	if rolling == nil || rolling.MaxSurge == nil || rolling.MaxSurge.String() != "0" || rolling.MaxUnavailable == nil || rolling.MaxUnavailable.String() != "1" {
		t.Fatalf("unexpected strategy: %+v", rolling)
	}
	affinity := d.Spec.Template.Spec.Affinity
	if affinity == nil || affinity.PodAntiAffinity == nil {
		t.Fatal("missing manager anti-affinity")
	}
	terms := affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if len(terms) != 1 || terms[0].TopologyKey != corev1.LabelHostname {
		t.Fatal(terms)
	}
	for _, sel := range []*metav1.LabelSelector{pdb.Spec.Selector, terms[0].LabelSelector} {
		selector, err := metav1.LabelSelectorAsSelector(sel)
		if err != nil || selector.Empty() || !selector.Matches(labels.Set(d.Spec.Template.Labels)) {
			t.Fatalf("selector %v does not target manager: %v", sel, err)
		}
	}
}

func TestKustomizeWatchNamespace(t *testing.T) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl required for Kustomize render")
	}
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("../../config")); err != nil {
		t.Fatal(err)
	}
	binding := filepath.Join(dir, "rbac/service_account.yaml")
	data, err := os.ReadFile(binding)
	if err != nil {
		t.Fatal(err)
	}
	defaultNamespace := []byte("namespace: default")
	if bytes.Count(data, defaultNamespace) != 1 {
		t.Fatal("expected a single default namespace in the manager RoleBinding fixture")
	}
	if err := os.WriteFile(binding, bytes.ReplaceAll(data, defaultNamespace, []byte("namespace: tenant-a")), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), "kubectl", "kustomize", filepath.Join(dir, "default")).CombinedOutput()
	if err != nil {
		t.Fatalf("kustomize: %v %s", err, out)
	}
	d := renderedObject[appsv1.Deployment](t, out, "Deployment")
	cfg := renderedObject[admissionv1.ValidatingWebhookConfiguration](t, out, "ValidatingWebhookConfiguration")
	if d == nil || cfg == nil || len(cfg.Webhooks) != 1 || cfg.Webhooks[0].NamespaceSelector == nil || cfg.Webhooks[0].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "tenant-a" {
		t.Fatal("incorrect webhook namespace")
	}
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == "manager" && slices.Contains(c.Args, "--watch-namespace=$(WATCH_NAMESPACE)") && slices.ContainsFunc(c.Env, func(v corev1.EnvVar) bool { return v.Name == "WATCH_NAMESPACE" && v.Value == "tenant-a" }) {
			return
		}
	}
	t.Fatal("manager does not watch tenant-a")
}

func TestConsoleAPIUsesExistingSecretOnlyWhenEnabled(t *testing.T) {
	for _, tc := range []struct {
		flag, value, secret string
	}{
		{"--set", "api=null", ""},
		{"--set-string", "api.basicAuthSecret=", ""},
		{"--set-string", "api.basicAuthSecret=console", "console"},
	} {
		output := render(t, tc.flag, tc.value)
		secret := tc.secret
		deployment := renderedObject[appsv1.Deployment](t, output, "Deployment")
		spec := deployment.Spec.Template.Spec
		container := spec.Containers[0]
		enabled := secret != ""
		if slices.Contains(container.Args, "--api-bind-address=:8443") != enabled || slices.Contains(container.Args, "--api-auth-dir=/var/run/console-auth") != enabled {
			t.Fatal("unexpected API arguments")
		}
		mounted := slices.ContainsFunc(container.VolumeMounts, func(m corev1.VolumeMount) bool {
			return m.Name == "console-auth" && m.ReadOnly && m.MountPath == "/var/run/console-auth" && m.SubPath == ""
		})
		volume := slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool {
			return v.Name == "console-auth" && v.Secret != nil && v.Secret.SecretName == secret
		})
		if mounted != enabled || volume != enabled || bytes.Contains(output, []byte("port: 8443")) != enabled {
			t.Fatal("unexpected credential mount or Service port")
		}
	}
}
