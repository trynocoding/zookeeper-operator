package build

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

func TestRenderServerJAAS(t *testing.T) {
	users := map[string][]byte{"app": []byte(`a "quote" and \ slash`)}
	got, err := RenderServerJAAS(users, "operator-test-secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{`user_super="operator-test-secret"`, `user_app="a \"quote\" and \\ slash"`} {
		if !strings.Contains(got, line) {
			t.Fatalf("JAAS file is missing %q", line)
		}
	}
	for _, users := range []map[string][]byte{
		nil, {"super": []byte("unexpected")}, {"untrusted.user": []byte("unexpected")},
		{"app": nil}, {"app": []byte("bad\npassword")}, {"app": []byte("${java.home}")},
	} {
		if got, err := RenderServerJAAS(users, "operator-test-secret"); err == nil || got != "" {
			t.Fatal("expected invalid input to produce no JAAS file")
		}
	}
}

func TestRenderServerJAASOrdersAccounts(t *testing.T) {
	// ensureServerJAAS compares the rendered bytes with an immutable Secret, so the
	// order must not depend on map iteration.
	users := map[string][]byte{"zeta": []byte("z"), "alpha": []byte("a"), "mid": []byte("m")}
	got, err := RenderServerJAAS(users, "operator-test-secret")
	if err != nil {
		t.Fatal(err)
	}
	want := "Server {\n  org.apache.zookeeper.server.auth.DigestLoginModule required\n" +
		"  user_super=\"operator-test-secret\"\n  user_alpha=\"a\"\n  user_mid=\"m\"\n  user_zeta=\"z\"\n  ;\n};\n"
	if got != want {
		t.Fatalf("JAAS file:\n got %q\nwant %q", got, want)
	}
}

func TestBuildClientAuthIsOptIn(t *testing.T) {
	c := testCluster()
	in := BuildInput{Cluster: c, Replicas: 3, SuperUserDigest: "super:test"}
	plain, err := Build(in)
	if err != nil {
		t.Fatal(err)
	}
	plainCfg := plain.StaticConfig.Data["zoo.cfg"]
	for _, fragment := range []string{"sessionRequireClientSASLAuth", "authProvider.", "fips-mode"} {
		if strings.Contains(plainCfg, fragment) {
			t.Errorf("the default ZooKeeper endpoint must allow unauthenticated sessions, found %q", fragment)
		}
	}
	if flags := serverFlags(t, plain.StatefulSet); !strings.Contains(flags, "-Dzookeeper.DigestAuthenticationProvider.superDigest=super:test") {
		t.Fatalf("a cluster without clientAuth lost its digest credential: %q", flags)
	}
	assertNoJAASArtifacts(t, plain.StatefulSet)

	c.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "users"}
	if _, err := Build(in); err == nil {
		t.Fatal("auth mode must not build without a JAAS Secret")
	}
	in.JAASSecretName = "jaas-rendered"
	in.JAASAdminHash = "test-pin"
	secure, err := Build(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"sessionRequireClientSASLAuth=true", "SASLAuthenticationProvider", "fips-mode=false"} {
		if !strings.Contains(secure.StaticConfig.Data["zoo.cfg"], fragment) {
			t.Errorf("missing %s from server config", fragment)
		}
	}
	flags := serverFlags(t, secure.StatefulSet)
	if !strings.Contains(flags, "-Dzookeeper.superUser=super") ||
		!strings.Contains(flags, "-Djava.security.auth.login.config=/client-auth/jaas.conf") || strings.Contains(flags, "superDigest") {
		t.Fatalf("unexpected JVM flags in JAAS mode: %q", flags)
	}
	template := secure.StatefulSet.Spec.Template
	if template.Annotations[JAASAdminHashAnnotation] != "test-pin" {
		t.Fatal("the Operator credential pin is missing")
	}
	found := false
	for _, volume := range template.Spec.Volumes {
		found = found || (volume.Name == jaasVolume && volume.Secret != nil && volume.Secret.SecretName == in.JAASSecretName)
	}
	if !found {
		t.Fatal("the managed JAAS file was not mounted from a Secret")
	}
}

// A rotated accounts Secret only reaches the Pods because its rendered JAAS
// Secret changes the pod template; the credential pin must do the same.
func TestBuildSeparatesJAASRevisions(t *testing.T) {
	c := testCluster()
	c.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "users"}
	revision := func(secretName, adminHash string) string {
		sts := BuildStatefulSet(BuildInput{Cluster: c, JAASSecretName: secretName, JAASAdminHash: adminHash}, "config")
		return sts.Spec.Template.Annotations[RevisionAnnotation]
	}
	base := revision("jaas-rendered", "test-pin")
	if base == "" {
		t.Fatal("the StatefulSet has no revision annotation")
	}
	if rotated := revision("jaas-rendered-v2", "test-pin"); rotated == base {
		t.Error("rotating the accounts Secret did not roll the Pods")
	}
	if replaced := revision("jaas-rendered", "other-pin"); replaced == base {
		t.Error("a replaced Operator credential did not roll the Pods")
	}
}

func serverFlags(t *testing.T, sts *appsv1.StatefulSet) string {
	t.Helper()
	for _, env := range sts.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "SERVER_JVMFLAGS" {
			return env.Value
		}
	}
	t.Fatal("the server container has no SERVER_JVMFLAGS environment variable")
	return ""
}

func assertNoJAASArtifacts(t *testing.T, sts *appsv1.StatefulSet) {
	t.Helper()
	for _, volume := range sts.Spec.Template.Spec.Volumes {
		if volume.Name == jaasVolume {
			t.Errorf("a cluster without clientAuth mounts a JAAS volume backed by %q", volume.Secret.SecretName)
		}
	}
	if _, found := sts.Spec.Template.Annotations[JAASAdminHashAnnotation]; found {
		t.Error("a cluster without clientAuth pins an Operator SASL credential")
	}
}

func TestRejectClientAuthOverrides(t *testing.T) {
	for _, key := range []string{"sessionRequireClientSASLAuth", "enforce.auth.schemes", "allowSaslFailedClients", "authProvider.2", "superUser", "superUser.secondary", "fips-mode"} {
		c := testCluster()
		c.Spec.Config.Extra = map[string]string{key: "override"}
		if _, err := RenderZooCfg(c); err == nil {
			t.Errorf("can override %s through config.extra", key)
		}
		if err := ValidateJVMOptions([]string{"-Dzookeeper." + key + "=override"}); err == nil {
			t.Errorf("can override %s through jvm.extraOptions", key)
		}
	}
	if err := ValidateJVMOptions([]string{"-Djava.security.auth.login.config=/some/other/file"}); err == nil {
		t.Fatal("can override the JAAS file location")
	}
}
