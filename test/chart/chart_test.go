package chart

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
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
	output := render(t, "--show-only", "templates/webhook.yaml")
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
		source.Webhooks[i].ClientConfig.Service.Name = webhook.ClientConfig.Service.Name
		source.Webhooks[i].ClientConfig.Service.Namespace = webhook.ClientConfig.Service.Namespace
	}
	if !reflect.DeepEqual(rendered.Webhooks, source.Webhooks) {
		t.Fatal("the Helm Chart changes the generated Webhook configuration outside the Service identity")
	}
}
