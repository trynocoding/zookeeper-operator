package webhookcert

import (
	"bytes"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCertificatePolicyValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
		ok     bool
	}{
		{"defaults", DefaultPolicy(), true},
		{"custom", Policy{3650, 365, 30}, true},
		{"max safe validity", Policy{100000, 99999, 1}, true},
		{"overflow guard", Policy{100001, 365, 30}, false},
		{"zero window", Policy{3650, 365, 0}, false},
		{"window equals leaf lifetime", Policy{3650, 30, 30}, false},
		{"leaf longer than root", Policy{365, 400, 30}, false},
		{"leaf equals root", Policy{365, 365, 30}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.policy.Validate()
			if (err == nil) != tc.ok {
				t.Fatalf("policy validation returned %v; want valid=%t", err, tc.ok)
			}
			if tc.ok {
				return
			}
			o := fixtureOptions
			o.Policy = tc.policy
			cli := fake.NewSimpleClientset()
			if err := o.Ensure(t.Context(), cli, fixtureTime, false); err == nil || len(cli.Actions()) != 0 {
				t.Fatalf("invalid policy should abort before cluster requests; err=%v, actions=%v", err, cli.Actions())
			}
		})
	}
}

func TestPolicyChangeAppliesOnlyOnNextIssuance(t *testing.T) {
	o := fixtureOptions
	o.Policy = Policy{CAValidityDays: 540, ServingValidityDays: 180, RenewBeforeDays: 30}
	cli := fake.NewSimpleClientset()
	ctx := t.Context()
	if err := o.Ensure(ctx, cli, fixtureTime, false); err != nil {
		t.Fatal(err)
	}
	get := func(name, key string) []byte {
		t.Helper()
		s, err := cli.CoreV1().Secrets(o.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return s.Data[key]
	}
	checkLifetime := func(cert []byte, wantDays int) {
		t.Helper()
		got, err := parseOne(cert)
		if err != nil {
			t.Fatal(err)
		}
		if got.NotAfter.Sub(got.NotBefore) != time.Duration(wantDays)*day {
			t.Fatalf("expected %d days, got %v", wantDays, got.NotAfter.Sub(got.NotBefore))
		}
	}
	ca := get(o.SigningSecret, CACert)
	old := get(o.ServingSecret, "tls.crt")
	checkLifetime(ca, 540)
	checkLifetime(old, 180)
	configs := cli.AdmissionregistrationV1().ValidatingWebhookConfigurations()
	if _, err := configs.Create(ctx, newTrust(o, ca), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	checkTime := fixtureTime.Add(139 * day) // Between the old 30-day and new 45-day windows.
	if err := o.Ensure(ctx, cli, checkTime, true); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(old, get(o.ServingSecret, "tls.crt")) {
		t.Fatal("old policy renewed too soon")
	}
	o.Policy = Policy{CAValidityDays: 720, ServingValidityDays: 70, RenewBeforeDays: 45}
	if err := o.Ensure(ctx, cli, checkTime, false); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(old, get(o.ServingSecret, "tls.crt")) {
		t.Fatal("bootstrap rewrote a valid serving certificate after the policy update")
	}
	if err := o.Ensure(ctx, cli, checkTime, true); err != nil {
		t.Fatal(err)
	}
	leaf := get(o.ServingSecret, "tls.crt")
	checkLifetime(leaf, 70)
	cfg, err := configs.Get(ctx, o.Configuration, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(old, leaf) || !bytes.Equal(ca, get(o.SigningSecret, CACert)) || !bytes.Equal(ca, cfg.Webhooks[1].ClientConfig.CABundle) {
		t.Fatal("policy change did not isolate renewal to the serving leaf")
	}
	if o.Policy.warnBeforeCA() != 435*day {
		t.Fatal("expected CA warning threshold based on the new serving validity")
	}
	// The requested CA age is not the observed CA age. An otherwise valid
	// policy cannot make this existing CA sign a leaf beyond its NotAfter.
	o.Policy.ServingValidityDays = 500
	o.Force = true
	if err := o.Ensure(ctx, cli, checkTime, true); err == nil || !strings.Contains(err.Error(), "full 500-day serving certificate") {
		t.Fatalf("expected the existing CA to limit the new validity, got %v", err)
	}
	if !bytes.Equal(leaf, get(o.ServingSecret, "tls.crt")) {
		t.Fatal("failed issuance replaced the previous serving certificate")
	}
}

func TestOfflineRootUsesCustomPolicy(t *testing.T) {
	o := fixtureOptions
	o.Policy = Policy{CAValidityDays: 3650, ServingValidityDays: 365, RenewBeforeDays: 30}
	material, err := o.NewRootMaterial(fixtureTime)
	if err != nil {
		t.Fatal(err)
	}
	for key, wantDays := range map[string]int{CACert: 3650, "tls.crt": 365} {
		cert, err := parseOne(material[key])
		if err != nil {
			t.Fatal(err)
		}
		if cert.NotAfter.Sub(cert.NotBefore) != time.Duration(wantDays)*day {
			t.Errorf("unexpected validity for offline %s", key)
		}
	}
}
