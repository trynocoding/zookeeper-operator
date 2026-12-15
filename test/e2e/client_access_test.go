package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

var _ = Describe("Client access", Serial, func() {
	sampleSpec("zk_private_registry.yaml", "pulls both images with registry credentials and spreads default replicas across three nodes", func(ctx SpecContext, cr *unstructured.Unstructured) {
		repo := os.Getenv("ZK_E2E_REGISTRY")
		Expect(repo).NotTo(BeEmpty())
		Expect(unstructured.SetNestedField(cr.Object, repo, "spec", "image", "repository")).To(Succeed())
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		nodes := make(map[string]struct{})
		for _, pod := range pods(Default, ctx, name) {
			Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			nodes[pod.Spec.NodeName] = struct{}{}
			Expect(pod.Spec.ImagePullSecrets).To(Equal([]corev1.LocalObjectReference{{Name: "zk-regcred"}}))
			image := And(HaveField("Image", repo+":"+zkTag), HaveField("ImagePullPolicy", corev1.PullAlways))
			Expect(pod.Spec.InitContainers).To(ContainElement(And(HaveField("Name", "init-config"), image)))
			Expect(pod.Spec.Containers).To(ContainElement(And(HaveField("Name", "zookeeper"), image)))
		}
		Expect(nodes).To(HaveLen(3))
	}, Label("smoke"))

	sampleSpec("zk_service_nodeport.yaml", "serves client traffic on a planned NodePort without advertising it in discovery", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		service := get(Default, ctx, name+"-client", &corev1.Service{})
		Expect(service.Spec.Type).To(Equal(corev1.ServiceTypeNodePort))
		Expect(service.Spec.Ports).To(ConsistOf(And(HaveField("Name", "client"), HaveField("Port", int32(2181)))))
		port := service.Spec.Ports[0].NodePort
		Expect(port).To(Equal(int32(30281)))

		By("reading and writing through the client Pod's node address and planned port")
		nodeIP := get(Default, ctx, clientPod, &corev1.Pod{}).Status.HostIP
		Expect(nodeIP).NotTo(BeEmpty())
		plainRoundTripAt(ctx, net.JoinHostPort(nodeIP, strconv.Itoa(int(port))))

		Expect(get(Default, ctx, name, &zkapi.ZookeeperCluster{}).Status.Endpoints.External).To(BeEmpty())
		Expect(discovery(Default, ctx, name)).To(And(
			HaveKeyWithValue("ZOOKEEPER", name+"-client"+clusterDNS+":2181"), Not(HaveKey("ZOOKEEPER_EXTERNAL")),
		))

		By("keeping the existing listener when the new port is occupied")
		reserved := &corev1.Service{}
		reserved.Name, reserved.Namespace = "reserved-port", namespace
		reserved.Spec.Type = corev1.ServiceTypeNodePort
		reserved.Spec.Ports = []corev1.ServicePort{{Port: 2181, NodePort: 30282}}
		Expect(kube.Create(ctx, reserved)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(kube.Delete(ctx, reserved))).To(Succeed())
		})

		members := podUIDs(Default, ctx, name)
		patch(ctx, name, `{"spec":{"services":{"client":{"nodePort":30282}}}}`)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			op := get(g, ctx, name, &zkapi.ZookeeperCluster{}).Status.Operation
			g.Expect(op.Phase).To(Equal(zkapi.OperationPhaseFailed))
			g.Expect(op.Message).To(ContainSubstring("30282"))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		Expect(get(Default, ctx, name+"-client", &corev1.Service{}).Spec.Ports[0].NodePort).To(Equal(port))
		value, err := probe(ctx, net.JoinHostPort(nodeIP, strconv.Itoa(int(port))), "-mode", "check")
		Expect(err).NotTo(HaveOccurred())
		Expect(value).To(Equal("0"))

		By("retrying the requested port after it becomes free without restarting members")
		Expect(kube.Delete(ctx, reserved)).To(Succeed())
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			g.Expect(get(g, ctx, name+"-client", &corev1.Service{}).Spec.Ports[0].NodePort).To(Equal(int32(30282)))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		waitMembers(ctx, name, 3)
		updated := get(Default, ctx, name+"-client", &corev1.Service{})
		Expect(updated.UID).To(Equal(service.UID))
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			value, err := probe(ctx, net.JoinHostPort(nodeIP, "30282"), "-mode", "check")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(Equal("0"))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())

		By("releasing the port and requesting automatic allocation")
		patch(ctx, name, `{"spec":{"services":{"client":{"type":"ClusterIP","nodePort":null}}}}`)
		waitMembers(ctx, name, 3)
		Expect(get(Default, ctx, name+"-client", &corev1.Service{}).Spec.Ports[0].NodePort).To(BeZero())
		patch(ctx, name, `{"spec":{"services":{"client":{"type":"NodePort"}}}}`)
		waitMembers(ctx, name, 3)
		Expect(get(Default, ctx, name+"-client", &corev1.Service{}).Spec.Ports[0].NodePort).To(BeNumerically(">", 0))
		Expect(podUIDs(Default, ctx, name)).To(Equal(members))
	})

	sampleSpec("zk_service_loadbalancer.yaml", "publishes and clears external addresses without exposing AdminServer", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		service := get(Default, ctx, name+"-client", &corev1.Service{})
		Expect(service.Spec.Type).To(Equal(corev1.ServiceTypeLoadBalancer))
		Expect(service.Spec.Ports).To(ConsistOf(HaveField("Port", int32(2181))))
		Expect(service.Annotations).To(HaveKeyWithValue("external-dns.alpha.kubernetes.io/hostname", "zk-lb.example.com"))
		Expect(get(Default, ctx, name+"-admin", &corev1.Service{}).Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
		Expect(discovery(Default, ctx, name)).NotTo(HaveKey("ZOOKEEPER_EXTERNAL"))

		checkExternalDiscovery(ctx, name, "2181")
	}, Label("smoke"))

	sampleSpec("zk_client_tls.yaml", "rejects plaintext and replaces the serving certificate under client writes", func(ctx SpecContext, cr *unstructured.Unstructured) {
		server := cr.GetName() + "-client" + clusterDNS
		endpoint := net.JoinHostPort(server, "2282")
		secret, _, err := unstructured.NestedString(cr.Object, "spec", "clientTLS", "secretName")
		Expect(err).NotTo(HaveOccurred())
		Expect(secret).NotTo(BeEmpty())
		issue := tlsIssuer(ctx, server)
		oldCertificate := issue(secret, 2)
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		Expect(discovery(Default, ctx, name)).To(And(
			HaveKeyWithValue("ZOOKEEPER_TLS", "true"), HaveKeyWithValue("ZOOKEEPER", endpoint),
		))
		tlsProbe := func(ctx context.Context, mode string) (string, error) {
			return probe(ctx, endpoint, "-mode", mode, "-ca", "/tmp/e2e-ca.crt", "-name", server)
		}
		Eventually(ctx, func(ctx context.Context) error {
			_, err := tlsProbe(ctx, "session")
			return err
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		_, err = tlsProbe(ctx, "init")
		Expect(err).NotTo(HaveOccurred())
		_, err = probe(ctx, endpoint, "-mode", "reject", "-ca", "/tmp/e2e-ca.crt", "-name", "wrong.example.test")
		Expect(err).NotTo(HaveOccurred())
		_, err = probe(ctx, endpoint, "-mode", "reject")
		Expect(err).NotTo(HaveOccurred())
		pod := get(Default, ctx, name+"-0", &corev1.Pod{})
		_, err = probe(ctx, net.JoinHostPort(pod.Status.PodIP, "2181"), "-mode", "reject")
		Expect(err).NotTo(HaveOccurred())
		fingerprint, err := tlsProbe(ctx, "peer")
		Expect(err).NotTo(HaveOccurred())
		Expect(fingerprint).To(Equal(oldCertificate))

		By("checking that external discovery uses the TLS port")
		patch(ctx, name, `{"spec":{"services":{"client":{"type":"LoadBalancer"}}}}`)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			g.Expect(get(g, ctx, name+"-client", &corev1.Service{}).Spec.Type).To(Equal(corev1.ServiceTypeLoadBalancer))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		checkExternalDiscovery(ctx, name, "2282")

		By("scaling a TLS ensemble through the API's scale subresource")
		scale(ctx, name, 5)
		waitMembers(ctx, name, 5)
		scale(ctx, name, 3)
		waitMembers(ctx, name, 3)
		Eventually(ctx, func(ctx context.Context) (string, error) {
			return tlsProbe(ctx, "check")
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Equal("0"))

		By("renewing the leaf certificate with the same CA during writes")
		newSecret := secret + "-renewed"
		newCertificate := issue(newSecret, 3)
		old := podUIDs(Default, ctx, name)
		waitWriter := startWriter(ctx, endpoint, "-ca", "/tmp/e2e-ca.crt", "-name", server)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			out, err := tlsProbe(ctx, "check")
			g.Expect(err).NotTo(HaveOccurred())
			value, err := strconv.Atoi(out)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(BeNumerically(">", 0))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		patch(ctx, name, fmt.Sprintf(`{"spec":{"clientTLS":{"secretName":%q}}}`, newSecret))
		waitRoll(ctx, name, old)
		for _, pod := range pods(Default, ctx, name) {
			Expect(pod.Spec.Volumes).To(ContainElement(And(HaveField("Name", "client-tls-secret"), HaveField("Secret.SecretName", newSecret))))
			got, err := probe(ctx, net.JoinHostPort(pod.Status.PodIP, "2282"), "-mode", "peer", "-ca", "/tmp/e2e-ca.crt", "-name", server)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(newCertificate), "the certificate served by %s", pod.Name)
		}
		expected := waitWriter(ctx)
		value, err := tlsProbe(ctx, "check")
		Expect(err).NotTo(HaveOccurred())
		Expect(value).To(Equal(expected))
	}, Label("smoke"))
})

func checkExternalDiscovery(ctx context.Context, name, port string) {
	GinkgoHelper()
	By("simulating the cloud controller's Service status, not its data plane")
	updateIngress(ctx, name, []corev1.LoadBalancerIngress{{Hostname: "external.example.test"}, {IP: "192.0.2.10"}})
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		external := "192.0.2.10:" + port + ",external.example.test:" + port
		g.Expect(get(g, ctx, name, &zkapi.ZookeeperCluster{}).Status.Endpoints.External).To(Equal(external))
		g.Expect(discovery(g, ctx, name)).To(HaveKeyWithValue("ZOOKEEPER_EXTERNAL", external))
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
	updateIngress(ctx, name, nil)
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		g.Expect(get(g, ctx, name, &zkapi.ZookeeperCluster{}).Status.Endpoints.External).To(BeEmpty())
		data := discovery(g, ctx, name)
		g.Expect(data).NotTo(HaveKey("ZOOKEEPER_EXTERNAL"))
		g.Expect(data).To(HaveKeyWithValue("ZOOKEEPER", name+"-client"+clusterDNS+":"+port))
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
}

func tlsIssuer(ctx context.Context, server string) func(string, int64) string {
	GinkgoHelper()
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "zk-e2e-ca"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	Expect(err).NotTo(HaveOccurred())
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	Expect(err).NotTo(HaveOccurred())
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	_, err = kubectl(ctx, bytes.NewReader(caPEM), "exec", "-i", clientPod, "--", "sh", "-c", "cat >/tmp/e2e-ca.crt")
	Expect(err).NotTo(HaveOccurred())
	return func(name string, serial int64) string {
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: server}, DNSNames: []string{server},
			NotBefore: now.Add(-time.Minute), NotAfter: now.Add(12 * time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).NotTo(HaveOccurred())
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
		Expect(err).NotTo(HaveOccurred())
		secret := &corev1.Secret{
			ObjectMeta: fixtureMetadata(name), Type: corev1.SecretTypeTLS, Immutable: ptr.To(true),
			Data: map[string][]byte{
				corev1.TLSCertKey:       pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
				corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}),
				"ca.crt":                caPEM,
			},
		}
		Expect(kube.Create(ctx, secret)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(kube.Delete(ctx, secret)).To(Succeed())
		}, NodeTimeout(30*time.Second))
		return fmt.Sprintf("%x", sha256.Sum256(der))
	}
}

func startWriter(ctx context.Context, endpoint string, options ...string) func(context.Context) string {
	GinkgoHelper()
	return startWriterMode(ctx, endpoint, "continuity", 10*time.Minute, options...)
}

func startWriterMode(ctx context.Context, endpoint, mode string, timeout time.Duration, options ...string) func(context.Context) string {
	GinkgoHelper()
	_, err := kubectl(ctx, nil, "exec", clientPod, "--", "rm", "-f", "/tmp/stop-writer")
	Expect(err).NotTo(HaveOccurred())
	writerCtx, cancel := context.WithTimeout(ctx, timeout+time.Minute)
	cmd := probeCommand(writerCtx, endpoint, append([]string{"-mode", mode, "-writer-timeout", timeout.String()}, options...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Start()
	if err != nil {
		cancel()
	}
	Expect(err).NotTo(HaveOccurred())
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	stop := func(ctx context.Context) error {
		_, err := kubectl(ctx, nil, "exec", clientPod, "--", "touch", "/tmp/stop-writer")
		return err
	}
	DeferCleanup(func(ctx SpecContext) {
		defer cancel()
		select {
		case <-done:
			return
		default:
		}
		_ = stop(ctx)
		cancel()
		<-done
		fmt.Fprintln(GinkgoWriter, stderr.String())
	}, NodeTimeout(30*time.Second))
	return func(ctx context.Context) string {
		Expect(stop(ctx)).To(Succeed())
		select {
		case <-done:
		case <-time.After(25 * time.Second):
			Fail("writer did not exit within 25 seconds of the stop request")
		case <-ctx.Done():
			Fail(ctx.Err().Error())
		}
		Expect(waitErr).NotTo(HaveOccurred(), stderr.String())
		fmt.Fprintln(GinkgoWriter, strings.TrimSpace(stderr.String()))
		return strings.TrimSpace(stdout.String())
	}
}
