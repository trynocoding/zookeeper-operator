package e2e

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

const (
	jaasTestUser        = "test_app"
	jaasTestPassword    = `dummy "quote" \ backslash test password`
	jaasRotatedPassword = `rotated "quote" \ backslash test password`
	jaasPath            = "/e2e-jaas-data"
	jaasValue           = "jaas-test-value"

	// Java clients must also leave FIPS mode, which disables DIGEST-MD5.
	jaasClientFlags = "-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-good"
	// Same client TLS settings as the TLS sample; tlsIssuer copies the CA into the client Pod.
	jaasTLSFlags = "-Dzookeeper.client.secure=true -Dzookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty" +
		" -Dzookeeper.ssl.trustStore.location=/tmp/e2e-ca.crt -Dzookeeper.ssl.trustStore.type=PEM"
)

var _ = Describe("JAAS client auth", Serial, func() {
	sampleSpec("zk_client_auth.yaml", "requires SASL credentials while the Operator still scales and rolls the ensemble", func(ctx SpecContext, cr *unstructured.Unstructured) {
		secretName, _, err := unstructured.NestedString(cr.Object, "spec", "clientAuth", "usersSecretName")
		Expect(err).NotTo(HaveOccurred())
		rotate := manageJAASUsers(ctx, secretName)
		name := create(ctx, cr)
		waitMembers(ctx, name, 3) // ConfigurationReady requires the Operator to have read /zookeeper/config.
		installJAASFiles(ctx)
		cli := readyJAASClient(ctx, name+"-client"+clusterDNS+":2181", "")

		By("doing real znode operations with valid, invalid, and omitted JAAS credentials")
		out, err := cli(jaasClientFlags, "create", jaasPath, jaasValue)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring("Created " + jaasPath))
		expectSessionRejection(ctx, cli, "-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-bad", "AuthFailed")
		expectSessionRejection(ctx, cli, "-Dzookeeper.sasl.client=false", "Session closed because client failed to authenticate")

		By("performing incremental reconfig through the Operator, not zkCli")
		scale(ctx, name, 5)
		waitMembers(ctx, name, 5)
		scale(ctx, name, 3)
		waitMembers(ctx, name, 3)

		By("rolling all Pods and checking both authenticated and anonymous behavior again")
		old := podUIDs(Default, ctx, name)
		patch(ctx, name, `{"spec":{"config":{"syncLimit":4}}}`)
		waitRoll(ctx, name, old)
		waitMembers(ctx, name, 3)
		out, err = cli(jaasClientFlags, "get", jaasPath)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring(jaasValue))
		expectSessionRejection(ctx, cli, "-Dzookeeper.sasl.client=false", "Session closed because client failed to authenticate")

		By("picking up accounts replaced under the same Secret name without a change to the CR")
		waitReconcilerIdle(ctx)
		old = podUIDs(Default, ctx, name)
		before := reconciliations(Default, ctx)
		rotate(ctx)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			g.Expect(reconciliations(g, ctx)).To(BeNumerically(">", before), "replacing the accounts Secret must start a reconciliation")
		}).WithTimeout(10 * time.Second).WithPolling(poll).Should(Succeed())
		waitRoll(ctx, name, old)
		installJAASFile(ctx, "jaas-rotated", jaasRotatedPassword)
		out, err = cli("-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/tmp/jaas-rotated", "get", jaasPath)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring(jaasValue))
		// jaasClientFlags still carries the password that was just replaced.
		expectSessionRejection(ctx, cli, jaasClientFlags, "AuthFailed")
	}, Label("smoke", "client-auth"))

	// Not a second sampleSpec: the suite requires one scenario per sample file, so this
	// combines the JAAS sample with the client TLS settings of the TLS sample.
	It("requires SASL credentials on the client TLS port while the Operator manages the ensemble", func(ctx SpecContext) {
		cr := readSample("zk_client_auth.yaml")
		cr.SetName("zk-jaas-tls")
		secretName, found, err := unstructured.NestedString(cr.Object, "spec", "clientAuth", "usersSecretName")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		users := secretName + "-tls"
		Expect(unstructured.SetNestedField(cr.Object, users, "spec", "clientAuth", "usersSecretName")).To(Succeed())
		Expect(unstructured.SetNestedField(cr.Object, "zk-jaas-tls-server", "spec", "clientTLS", "secretName")).To(Succeed())
		server := cr.GetName() + "-client" + clusterDNS
		issue := tlsIssuer(ctx, server)
		issue("zk-jaas-tls-server", 2)
		manageJAASUsers(ctx, users)
		name := create(ctx, cr)
		// ConfigurationReady requires the Operator to complete a TLS and a SASL handshake.
		waitMembers(ctx, name, 3)
		installJAASFiles(ctx)
		cli := readyJAASClient(ctx, net.JoinHostPort(server, "2282"), jaasTLSFlags)

		By("doing znode operations over TLS with JAAS credentials")
		out, err := cli(jaasClientFlags, "create", jaasPath, jaasValue)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring("Created " + jaasPath))
		expectSessionRejection(ctx, cli, "-Dzookeeper.sasl.client=false", "Session closed because client failed to authenticate")

		By("reconfiguring a TLS and SASL ensemble through the Operator")
		scale(ctx, name, 5)
		waitMembers(ctx, name, 5)
		scale(ctx, name, 3)
		waitMembers(ctx, name, 3)
		out, err = cli(jaasClientFlags, "get", jaasPath)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring(jaasValue))
	}, Label("client-auth"), SpecTimeout(12*time.Minute))
})

// reconciliations reads how often the Operator has reconciled since it started. The
// cluster controller is the only one its manager runs.
func reconciliations(g Gomega, ctx context.Context) int {
	GinkgoHelper()
	out, err := kubectl(ctx, nil, "get", "--raw",
		"/api/v1/namespaces/zookeeper-operator-system/services/zookeeper-operator-metrics:metrics/proxy/metrics")
	g.Expect(err).NotTo(HaveOccurred())
	total := 0
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "controller_runtime_reconcile_total{") {
			continue
		}
		count, err := strconv.ParseFloat(strings.Fields(line)[1], 64)
		g.Expect(err).NotTo(HaveOccurred())
		total += int(count)
	}
	return total
}

// waitReconcilerIdle waits until the Operator has stopped reconciling on its own. A
// finished rollout leaves delayed reconciliations behind, and one of them would pick
// up a replaced accounts Secret even without a watch for it. The quiet period is
// longer than any periodic requeue the reconciler schedules.
func waitReconcilerIdle(ctx context.Context) {
	GinkgoHelper()
	last, quietSince := reconciliations(Default, ctx), time.Now()
	Eventually(ctx, func(g Gomega, ctx context.Context) time.Duration {
		if current := reconciliations(g, ctx); current != last {
			last, quietSince = current, time.Now()
		}
		return time.Since(quietSince)
	}).WithTimeout(2*time.Minute).WithPolling(poll).Should(BeNumerically(">=", 30*time.Second), "the Operator keeps reconciling a settled cluster")
}

// manageJAASUsers creates the immutable accounts Secret that a CR references. It
// returns a function that replaces that Secret under the same name with a
// different password, which is the only way to change accounts in place.
func manageJAASUsers(ctx context.Context, name string) func(context.Context) {
	GinkgoHelper()
	password, current := jaasTestPassword, &corev1.Secret{}
	create := func(ctx context.Context) *corev1.Secret {
		secret := &corev1.Secret{
			ObjectMeta: fixtureMetadata(name),
			Type:       build.JAASUsersSecretType,
			Immutable:  ptr.To(true),
			StringData: map[string]string{jaasTestUser: password},
		}
		Expect(kube.Create(ctx, secret)).To(Succeed())
		return secret
	}
	current = create(ctx)
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(kube.Delete(ctx, current))).To(Succeed())
	}, NodeTimeout(30*time.Second))
	return func(ctx context.Context) {
		GinkgoHelper()
		Expect(kube.Delete(ctx, current)).To(Succeed())
		key := client.ObjectKeyFromObject(current)
		Eventually(ctx, func(ctx context.Context) error {
			return kube.Get(ctx, key, &corev1.Secret{})
		}).WithTimeout(30 * time.Second).WithPolling(poll).Should(MatchError(apierrors.IsNotFound, "the previous accounts Secret no longer exists"))
		password = jaasRotatedPassword
		current = create(ctx)
	}
}

// installJAASFiles writes one valid and one invalid client login file into the client Pod.
func installJAASFiles(ctx context.Context) {
	GinkgoHelper()
	installJAASFile(ctx, "jaas-good", jaasTestPassword)
	installJAASFile(ctx, "jaas-bad", "wrong-test-password")
}

func installJAASFile(ctx context.Context, file, password string) {
	GinkgoHelper()
	jaas := fmt.Sprintf(`Client { org.apache.zookeeper.server.auth.DigestLoginModule required username=%q password=%q; };`, jaasTestUser, password)
	_, err := kubectl(ctx, strings.NewReader(jaas), "exec", "-i", clientPod, "--", "sh", "-c", `umask 077; cat > "/tmp/$1"`, "jaas", file)
	Expect(err).NotTo(HaveOccurred())
}

// waitMembers observes the ensemble, but the client Pod may still see a
// refused Service connection. Retry only a read before the one-shot create.
func readyJAASClient(ctx context.Context, endpoint, tlsFlags string) func(string, ...string) (string, error) {
	GinkgoHelper()
	By("waiting for an authenticated read through the client Service")
	flagsFor := func(flags string) string { return strings.TrimSpace(flags + " " + tlsFlags) }
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		out, err := jaasCLI(ctx, endpoint, flagsFor(jaasClientFlags), "stat", "/zookeeper")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(out).To(ContainSubstring("cZxid = "))
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
	return func(flags string, args ...string) (string, error) {
		return jaasCLI(ctx, endpoint, flagsFor(flags), args...)
	}
}

// jaasCLI runs zkCli.sh against an endpoint with the given JVM flags. Every run
// starts a JVM and a full handshake, and a rejected client can retry before it
// reports, so allow a minute instead of the default 15 seconds.
func jaasCLI(ctx context.Context, endpoint, flags string, args ...string) (string, error) {
	GinkgoHelper()
	// zkCli prints even the successful "Created" confirmation to stderr.
	return kubectlWithTimeout(ctx, time.Minute, nil, append([]string{"exec", clientPod, "--", "sh", "-c",
		`export CLIENT_JVMFLAGS="$1"; shift; exec zkCli.sh "$@" 2>&1`, "jaas", flags, "-server", endpoint}, args...)...)
}

// expectSessionRejection checks that flags without valid JAAS credentials are
// refused before any znode data is returned.
func expectSessionRejection(ctx context.Context, cli func(string, ...string) (string, error), flags, message string) {
	GinkgoHelper()
	out, err := cli(flags, "get", jaasPath)
	if err != nil {
		out = err.Error() // The CLI's error exit may include the protocol error on stderr.
	}
	Expect(out).To(ContainSubstring(message))
	Expect(out).NotTo(ContainSubstring(jaasValue))
}
