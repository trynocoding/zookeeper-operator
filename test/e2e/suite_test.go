package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

const (
	namespace  = "default" // The installed manager and its RoleBinding target default.
	clientPod  = "e2e-client"
	sampleDir  = "../../config/samples"
	settle     = 4 * time.Minute
	poll       = 2 * time.Second
	revision   = "zookeeper.operator.io/revision"
	instance   = "app.kubernetes.io/instance"
	clusterDNS = ".default.svc.cluster.local"
)

var (
	kube              client.Client
	kubeconfig, zkTag string
	activeCluster     string // specs are serial and share a disposable kind cluster
	sampleFiles       []string
)

func TestE2E(t *testing.T) {
	kubeconfig = os.Getenv("ZK_E2E_KUBECONFIG")
	if kubeconfig == "" {
		t.Skip("use make test-e2e to provision a disposable kind cluster")
	}
	RegisterFailHandler(Fail)
	RunSpecs(t, "ZooKeeper Operator E2E")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	// The tree has been built at this point, even if a label filter is active.
	files, err := filepath.Glob(filepath.Join(sampleDir, "*.yaml"))
	Expect(err).NotTo(HaveOccurred())
	Expect(files).NotTo(BeEmpty())
	for i, file := range files {
		files[i] = filepath.Base(file)
	}
	Expect(sampleFiles).To(ConsistOf(files), "each sample needs exactly one E2E scenario")

	zkTag = os.Getenv("ZK_TAG")
	Expect(zkTag).NotTo(BeEmpty())
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	Expect(err).NotTo(HaveOccurred())
	config.Timeout = 10 * time.Second
	scheme := runtime.NewScheme()
	Expect(corev1.AddToScheme(scheme)).To(Succeed())
	Expect(appsv1.AddToScheme(scheme)).To(Succeed())
	Expect(policyv1.AddToScheme(scheme)).To(Succeed())
	Expect(zkapi.AddToScheme(scheme)).To(Succeed())
	kube, err = client.New(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	By("waiting for the admission Service from the API server")
	definition := readSample("zk_v1alpha1_zookeepercluster.yaml")
	Eventually(ctx, func(ctx context.Context) error {
		// Deployment readiness does not ensure the kube-proxy rules exist yet.
		return kube.Create(ctx, definition.DeepCopy(), client.DryRunAll)
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())

	By("starting a client outside the ZooKeeper pods")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: clientPod, Namespace: namespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "probe", Image: "zookeeper:" + zkTag, Command: []string{"sleep", "3600"}}},
		},
	}
	Expect(kube.Create(ctx, pod)).To(Succeed())
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		current := get(g, ctx, clientPod, &corev1.Pod{})
		g.Expect(current.Status.Conditions).To(ContainElement(And(
			HaveField("Type", corev1.PodReady), HaveField("Status", corev1.ConditionTrue),
		)))
	}).WithTimeout(90 * time.Second).WithPolling(poll).Should(Succeed())
	binary, err := os.Open(os.Getenv("ZK_E2E_PROBE"))
	Expect(err).NotTo(HaveOccurred())
	defer binary.Close()
	_, err = kubectlWithTimeout(ctx, time.Minute, binary, "exec", "-i", clientPod, "--", "sh", "-c", "cat >/tmp/client && chmod +x /tmp/client")
	Expect(err).NotTo(HaveOccurred())
}, NodeTimeout(4*time.Minute))

func sampleSpec(file, description string, body func(SpecContext, *unstructured.Unstructured), decorators ...any) {
	sampleFiles = append(sampleFiles, file)
	args := append([]any{Label("samples", strings.TrimSuffix(file, ".yaml")), SpecTimeout(12 * time.Minute)}, decorators...)
	It(file+": "+description, append(args, func(ctx SpecContext) {
		body(ctx, readSample(file))
	})...)
}

func readSample(file string) *unstructured.Unstructured {
	GinkgoHelper()
	raw, err := os.ReadFile(filepath.Join(sampleDir, file))
	Expect(err).NotTo(HaveOccurred())
	cr := &unstructured.Unstructured{}
	Expect(yaml.UnmarshalStrict(raw, &cr.Object)).To(Succeed())
	Expect(cr.GetNamespace()).To(Equal(namespace))
	// Only override image.tag when selecting a different test version; all other
	// sample fields are sent verbatim, including explicit false and zero values.
	if zkTag != "3.9.7" {
		Expect(unstructured.SetNestedField(cr.Object, zkTag, "spec", "image", "tag")).To(Succeed())
	}
	return cr
}

func create(ctx context.Context, cr *unstructured.Unstructured) string {
	GinkgoHelper()
	name := cr.GetName()
	activeCluster = name
	Expect(kube.Create(ctx, cr)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		deleteCluster(ctx, name)
		// Retain is the default. Remove the test's claims only after the CR has
		// finalized, so the next sample cannot adopt data from a prior spec.
		for _, pvc := range claims(Default, ctx, name) {
			Expect(client.IgnoreNotFound(kube.Delete(ctx, &pvc))).To(Succeed())
		}
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			g.Expect(claims(g, ctx, name)).To(BeEmpty())
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
	}, NodeTimeout(3*time.Minute))
	return name
}

func deleteCluster(ctx context.Context, name string) {
	GinkgoHelper()
	key := client.ObjectKey{Namespace: namespace, Name: name}
	cr := &zkapi.ZookeeperCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	Expect(client.IgnoreNotFound(kube.Delete(ctx, cr, client.PropagationPolicy(metav1.DeletePropagationForeground)))).To(Succeed())
	Eventually(ctx, func(ctx context.Context) error {
		err := kube.Get(ctx, key, cr)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("%s still exists (finalizers %v)", name, cr.Finalizers)
	}).WithTimeout(2 * time.Minute).WithPolling(poll).Should(Succeed())
}

func get[T client.Object](g Gomega, ctx context.Context, name string, out T) T {
	GinkgoHelper()
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, out)).To(Succeed(), "get %s (%T)", name, out)
	return out
}

func patch(ctx context.Context, name, merge string) {
	GinkgoHelper()
	cr := &zkapi.ZookeeperCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	Expect(kube.Patch(ctx, cr, client.RawPatch(types.MergePatchType, []byte(merge)))).To(Succeed())
}

func waitMembers(ctx context.Context, name string, n int32) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		cr := get(g, ctx, name, &zkapi.ZookeeperCluster{})
		g.Expect(cr.Status.Replicas).To(Equal(n))
		g.Expect(cr.Status.ReadyReplicas).To(Equal(n))
		g.Expect(cr.Status.Members).To(HaveLen(int(n)))
		for _, member := range cr.Status.Members {
			g.Expect(member.Ready && member.Synced).To(BeTrue(), "member %v", member)
		}
		condition(g, cr, "Available", metav1.ConditionTrue)
		condition(g, cr, "ConfigurationReady", metav1.ConditionTrue)
		condition(g, cr, "Progressing", metav1.ConditionFalse)
	}).WithTimeout(settle).WithPolling(poll).Should(Succeed(), "%s should converge to %d synchronized members", name, n)
}

func condition(g Gomega, cr *zkapi.ZookeeperCluster, kind string, status metav1.ConditionStatus) metav1.Condition {
	GinkgoHelper()
	c := meta.FindStatusCondition(cr.Status.Conditions, kind)
	g.Expect(c).NotTo(BeNil(), "looking for %s in %v", kind, cr.Status.Conditions)
	g.Expect(c.ObservedGeneration).To(Equal(cr.Generation), "%s has stale status", kind)
	g.Expect(c.Status).To(Equal(status), "%s: %s", kind, c.Message)
	return *c
}

func pods(g Gomega, ctx context.Context, name string) []corev1.Pod {
	GinkgoHelper()
	var result corev1.PodList
	g.Expect(kube.List(ctx, &result, client.InNamespace(namespace), client.MatchingLabels{instance: name})).To(Succeed())
	return result.Items
}

func claims(g Gomega, ctx context.Context, name string) []corev1.PersistentVolumeClaim {
	GinkgoHelper()
	var result corev1.PersistentVolumeClaimList
	g.Expect(kube.List(ctx, &result, client.InNamespace(namespace), client.MatchingLabels{instance: name})).To(Succeed())
	return result.Items
}

func scale(ctx context.Context, name string, replicas int) {
	GinkgoHelper()
	_, err := kubectl(ctx, nil, "scale", "zk/"+name, "--replicas="+strconv.Itoa(replicas))
	Expect(err).NotTo(HaveOccurred())
}

func probeCommand(ctx context.Context, endpoint string, args ...string) *exec.Cmd {
	return kubeCommand(ctx, append([]string{"exec", clientPod, "--", "/tmp/client", "-endpoint", endpoint}, args...)...)
}

func probe(ctx context.Context, endpoint string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return commandOutput(probeCommand(ctx, endpoint, args...))
}

func plainRoundTrip(ctx context.Context, name string) {
	GinkgoHelper()
	plainRoundTripAt(ctx, name+"-client"+clusterDNS+":2181")
}

func plainRoundTripAt(ctx context.Context, endpoint string) {
	GinkgoHelper()
	Eventually(ctx, func(ctx context.Context) error {
		_, err := probe(ctx, endpoint, "-mode", "session")
		return err
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
	_, err := probe(ctx, endpoint, "-mode", "init")
	Expect(err).NotTo(HaveOccurred())
	value, err := probe(ctx, endpoint, "-mode", "check")
	Expect(err).NotTo(HaveOccurred())
	Expect(value).To(Equal("0"))
}

func kubeCommand(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "kubectl", append([]string{"--kubeconfig", kubeconfig, "-n", namespace}, args...)...)
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func kubectl(ctx context.Context, stdin io.Reader, args ...string) (string, error) {
	return kubectlWithTimeout(ctx, 15*time.Second, stdin, args...)
}

func kubectlWithTimeout(ctx context.Context, timeout time.Duration, stdin io.Reader, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := kubeCommand(ctx, args...)
	cmd.Stdin = stdin
	return commandOutput(cmd)
}

func commandOutput(cmd *exec.Cmd) (string, error) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	result, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s: %w\n%s%s", strings.Join(cmd.Args[1:], " "), err, result, stderr.Bytes())
	}
	return strings.TrimSpace(string(result)), nil
}

var _ = JustAfterEach(func(ctx SpecContext) {
	name := activeCluster
	activeCluster = ""
	if !CurrentSpecReport().Failed() || name == "" {
		return
	}
	for _, args := range [][]string{
		{"describe", "zk", name},
		{"get", "pods,sts,pdb,pvc,svc", "-l", instance + "=" + name, "-o", "wide"},
		{"describe", "pods", "-l", instance + "=" + name},
		{"logs", "-l", instance + "=" + name, "-c", "zookeeper", "--prefix", "--tail=30"},
	} {
		output, err := kubectl(ctx, nil, args...)
		fmt.Fprintf(GinkgoWriter, "$ kubectl %s\n%s\n", strings.Join(args, " "), output)
		if err != nil {
			fmt.Fprintln(GinkgoWriter, err)
		}
	}
}, NodeTimeout(90*time.Second)) // Four commands, each with a 15s deadline and up to 5s to drain output.

func discovery(g Gomega, ctx context.Context, name string) map[string]string {
	GinkgoHelper()
	return get(g, ctx, name+"-discovery", &corev1.ConfigMap{}).Data
}

func updateIngress(ctx context.Context, name string, ingress []corev1.LoadBalancerIngress) {
	GinkgoHelper()
	Eventually(ctx, func(ctx context.Context) error {
		svc := &corev1.Service{}
		if err := kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name + "-client"}, svc); err != nil {
			return err
		}
		svc.Status.LoadBalancer.Ingress = ingress
		return kube.Status().Update(ctx, svc)
	}).WithTimeout(20 * time.Second).WithPolling(poll).Should(Succeed())
}

func podUIDs(g Gomega, ctx context.Context, name string) map[string]string {
	GinkgoHelper()
	uids := make(map[string]string)
	for _, pod := range pods(g, ctx, name) {
		uids[pod.Name] = string(pod.UID)
	}
	return uids
}

func waitRoll(ctx context.Context, name string, previous map[string]string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		current := podUIDs(g, ctx, name)
		g.Expect(current).To(HaveLen(len(previous)))
		for pod, old := range previous {
			g.Expect(current).To(HaveKey(pod))
			g.Expect(current[pod]).NotTo(Equal(old), "%s should have been replaced", pod)
		}
	}).WithTimeout(settle).WithPolling(poll).Should(Succeed())
	waitMembers(ctx, name, int32(len(previous)))
}

func fixtureMetadata(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: namespace}
}

func wantBoundClaims(g Gomega, ctx context.Context, name string, n int) []corev1.PersistentVolumeClaim {
	GinkgoHelper()
	pvcs := claims(g, ctx, name)
	g.Expect(pvcs).To(HaveLen(n))
	for _, pvc := range pvcs {
		g.Expect(pvc.Status.Phase).To(Equal(corev1.ClaimBound), "claim %s", pvc.Name)
		g.Expect(pvc.Spec.StorageClassName).To(Equal(ptr.To("local-path")))
	}
	return pvcs
}
