package webhookcert

import (
	"bytes"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

var fixtureOptions = Options{
	Namespace: "custom-ns", Service: "custom-svc", Webhook: DefaultWebhook, Configuration: DefaultConfiguration,
	ServingSecret: "serving", SigningSecret: "signer", Release: "custom-release", Policy: DefaultPolicy(),
}

// Exercise dates after 2049 (GeneralizedTime) without relying on the host clock.
var fixtureTime = time.Date(2070, 1, 1, 12, 0, 0, 0, time.UTC)

func newTrust(o Options, bundle []byte) *admissionv1.ValidatingWebhookConfiguration {
	metadata := o.metadata(o.Configuration)
	metadata.Namespace, metadata.ResourceVersion = "", "1"
	return &admissionv1.ValidatingWebhookConfiguration{
		ObjectMeta: metadata,
		Webhooks: []admissionv1.ValidatingWebhook{
			{Name: "unrelated.example.io"},
			{Name: o.Webhook, ClientConfig: admissionv1.WebhookClientConfig{
				Service: &admissionv1.ServiceReference{Namespace: o.Namespace, Name: o.Service}, CABundle: bundle,
			}},
		},
	}
}

func fixtureSecrets(t *testing.T, o Options, caAt, leafAt time.Time, host string) (*corev1.Secret, *corev1.Secret) {
	t.Helper()
	root, err := newCA(o.host(), caAt, o.Policy.caLifetime())
	if err != nil {
		t.Fatal(err)
	}
	ca, err := loadAuthority(root, leafAt)
	if err != nil {
		t.Fatal(err)
	}
	data, err := ca.sign(host, root[CACert], leafAt, o.Policy.leafLifetime())
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{ObjectMeta: o.metadata(o.SigningSecret), Data: root},
		&corev1.Secret{ObjectMeta: o.metadata(o.ServingSecret), Type: corev1.SecretTypeTLS, Data: data}
}

func TestBootstrapAndInject(t *testing.T) {
	o := fixtureOptions
	cli := fake.NewSimpleClientset()
	if err := o.Ensure(t.Context(), cli, fixtureTime, false); err != nil {
		t.Fatal(err)
	}
	secrets := cli.CoreV1().Secrets(o.Namespace)
	serving, err := secrets.Get(t.Context(), o.ServingSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ca, err := parseOne(serving.Data[CACert])
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := checkLeaf(serving.Data, ca, o.host(), fixtureTime)
	if err != nil {
		t.Fatal(err)
	}
	if leaf.NotAfter.Sub(leaf.NotBefore) != o.Policy.leafLifetime() || ca.NotAfter.Sub(ca.NotBefore) != o.Policy.caLifetime() || len(serving.Data[CAKey]) != 0 {
		t.Fatal("unexpected certificate lifetime or signing key in serving Secret")
	}
	configs := cli.AdmissionregistrationV1().ValidatingWebhookConfigurations()
	if _, err := configs.Create(t.Context(), newTrust(o, nil), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := o.Inject(t.Context(), cli, fixtureTime); err != nil {
		t.Fatal(err)
	}
	cfg, err := configs.Get(t.Context(), o.Configuration, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Webhooks[0].ClientConfig.CABundle) != 0 || !bytes.Equal(cfg.Webhooks[1].ClientConfig.CABundle, serving.Data[CACert]) {
		t.Fatal("CA was not injected into the named webhook")
	}
	cli.ClearActions()
	if err := o.Ensure(t.Context(), cli, fixtureTime, true); err != nil {
		t.Fatal(err)
	}
	if err := o.Inject(t.Context(), cli, fixtureTime); err != nil {
		t.Fatal(err)
	}
	for _, action := range cli.Actions() {
		if action.GetVerb() != "get" {
			t.Errorf("healthy state should not cause writes, got %s", action.GetVerb())
		}
	}
}

func TestBootstrapRepairsMissingServingSecretWithoutChangingTrust(t *testing.T) {
	o := fixtureOptions
	signer, _ := fixtureSecrets(t, o, fixtureTime, fixtureTime, o.host())
	cli := fake.NewSimpleClientset(signer, newTrust(o, signer.Data[CACert]))
	if err := o.Ensure(t.Context(), cli, fixtureTime, true); err == nil {
		t.Fatal("renew should not create a missing Secret")
	}
	if err := o.Ensure(t.Context(), cli, fixtureTime, false); err != nil {
		t.Fatal(err)
	}
	serving, err := cli.CoreV1().Secrets(o.Namespace).Get(t.Context(), o.ServingSecret, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(signer.Data[CACert], serving.Data[CACert]) {
		t.Fatal("bootstrap used a different CA for the replacement leaf")
	}
	for _, action := range cli.Actions() {
		if action.GetVerb() == "get" {
			continue
		}
		if create, ok := action.(k8stest.CreateAction); !ok || create.GetObject().(*corev1.Secret).Name != o.ServingSecret {
			t.Fatalf("unexpected write: %v", action)
		}
	}
}

func TestRenewalWithDualTrust(t *testing.T) {
	o := fixtureOptions
	for _, remaining := range []time.Duration{24 * time.Hour, -24 * time.Hour} {
		t.Run(remaining.String(), func(t *testing.T) {
			issuedAt := fixtureTime.Add(-o.Policy.leafLifetime() + remaining + clockSkew)
			signer, serving := fixtureSecrets(t, o, issuedAt, issuedAt, o.host())
			other, err := newCA(o.host(), fixtureTime, o.Policy.caLifetime())
			if err != nil {
				t.Fatal(err)
			}
			bundle := append(bytes.Clone(other[CACert]), signer.Data[CACert]...)
			cli := fake.NewSimpleClientset(signer, serving, newTrust(o, bundle))
			conflict := 0
			cli.PrependReactor("update", "secrets", func(action k8stest.Action) (bool, runtime.Object, error) {
				conflict++
				if conflict == 1 {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, o.ServingSecret, apierrors.NewBadRequest("simulated race"))
				}
				return false, nil, nil
			})
			if err := o.Ensure(t.Context(), cli, fixtureTime, true); err != nil {
				t.Fatal(err)
			}
			if err := o.Inject(t.Context(), cli, fixtureTime); err != nil {
				t.Fatal(err)
			}
			got, err := cli.CoreV1().Secrets(o.Namespace).Get(t.Context(), o.ServingSecret, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if conflict != 2 || bytes.Equal(got.Data["tls.crt"], serving.Data["tls.crt"]) || bytes.Equal(got.Data["tls.key"], serving.Data["tls.key"]) || !bytes.Equal(got.Data[CACert], signer.Data[CACert]) {
				t.Fatal("renewal did not retry the conflict or rotate only the serving key pair")
			}
			for _, action := range cli.Actions() {
				if action.Matches("patch", "validatingwebhookconfigurations") {
					t.Fatal("overlapping trust must not be patched")
				}
			}
		})
	}
}

func TestBootstrapRefusesUnsafeStates(t *testing.T) {
	o := fixtureOptions
	ca, leaf := fixtureSecrets(t, o, fixtureTime, fixtureTime, o.host())
	other, otherLeaf := fixtureSecrets(t, o, fixtureTime, fixtureTime, o.host())
	wrongSANCA, wrongSAN := fixtureSecrets(t, o, fixtureTime, fixtureTime, "other.custom-ns.svc")
	foreign := o
	foreign.Release = "another-release"
	foreignSecret := leaf.DeepCopy()
	foreignSecret.Annotations[releaseNameAnnotation] = foreign.Release
	badConfig := newTrust(o, ca.Data[CACert])
	badConfig.Webhooks[1].ClientConfig.Service.Name = "other"
	malformed := append(bytes.Clone(ca.Data[CACert]), []byte("not PEM")...)
	malformedFirst := append([]byte("-----BEGIN CERTIFICATE-----\ninvalid PEM\n"), ca.Data[CACert]...)
	for _, tc := range []struct {
		name, contains string
		objects        []runtime.Object
	}{
		{"no keys for existing config", "signing CA is missing", []runtime.Object{newTrust(o, nil)}},
		{"missing signer", "signing CA is missing", []runtime.Object{leaf}},
		{"wrong trust", "does not contain", []runtime.Object{ca, newTrust(o, other.Data[CACert])}},
		{"inconsistent Secrets", "does not match", []runtime.Object{ca, otherLeaf, newTrust(o, ca.Data[CACert])}},
		{"foreign config", "does not belong", []runtime.Object{newTrust(foreign, nil)}},
		{"foreign Secret", "does not belong", []runtime.Object{foreignSecret}},
		{"wrong Service reference", "immutable", []runtime.Object{badConfig}},
		{"wrong SAN", "Service SAN", []runtime.Object{wrongSANCA, wrongSAN}},
		{"malformed bundle", "parse caBundle", []runtime.Object{ca, leaf, newTrust(o, malformed)}},
		{"valid PEM after a malformed block", "parse caBundle", []runtime.Object{ca, leaf, newTrust(o, malformedFirst)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := fake.NewSimpleClientset(tc.objects...)
			err := o.Ensure(t.Context(), cli, fixtureTime, false)
			if err == nil || !strings.Contains(err.Error(), tc.contains) {
				t.Fatalf("got %v, want %q", err, tc.contains)
			}
			for _, action := range cli.Actions() {
				if action.GetVerb() != "get" {
					t.Fatalf("unexpected write: %s", action.GetVerb())
				}
			}
		})
	}
}

func TestSignerCannotOutliveCA(t *testing.T) {
	o := fixtureOptions
	caAt := fixtureTime.Add(-o.Policy.caLifetime() + o.Policy.leafLifetime() - 24*time.Hour)
	ca, leaf := fixtureSecrets(t, o, caAt, fixtureTime.Add(-48*time.Hour), o.host())
	cli := fake.NewSimpleClientset(ca, leaf, newTrust(o, ca.Data[CACert]))
	o.Force = true
	if err := o.Ensure(t.Context(), cli, fixtureTime, true); err == nil || !strings.Contains(err.Error(), "expires too soon") {
		t.Fatalf("did not refuse an overlong leaf, got %v", err)
	}
}
