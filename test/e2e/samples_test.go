package e2e

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

var _ = Describe("Sample configurations", Serial, func() {
	sampleSpec("zk_v1alpha1_zookeepercluster.yaml", "starts a three-member ensemble and retains volumes on CR deletion", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		Expect(discovery(Default, ctx, name)).To(HaveKeyWithValue("ZOOKEEPER", name+"-client"+clusterDNS+":2181"))

		By("deleting the cluster without deleting its retained claims")
		before := claimUIDs(ctx, name, 3)
		deleteCluster(ctx, name)
		Expect(claimUIDs(ctx, name, 3)).To(Equal(before))
	}, Label("smoke"))

	sampleSpec("zk_production.yaml", "starts five members with separate transaction logs, JVM and PDB settings", production(5, "20Gi", "10Gi", "2048m", 3))
	sampleSpec("zk_production_small.yaml", "starts the smaller production profile with separate persistent volumes", production(3, "2Gi", "1Gi", "512m", 2))

	sampleSpec("zk_admin_disabled.yaml", "serves client traffic and becomes healthy via 4lw without AdminServer", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		pod := get(Default, ctx, name+"-0", &corev1.Pod{})
		Expect(pod.Spec.Containers[0].ReadinessProbe.Exec).NotTo(BeNil())
		Expect(pod.Spec.Containers[0].ReadinessProbe.Exec.Command).To(ContainElement(ContainSubstring("srvr")))
		_, err := probe(ctx, net.JoinHostPort(pod.Status.PodIP, "8080"), "-mode", "tcp-closed")
		Expect(err).NotTo(HaveOccurred())
		Expect(appliedConfig(ctx, name)).To(ContainSubstring("4lw.commands.whitelist=ruok,srvr,mntr,stat"))
	})

	sampleSpec("zk_observability.yaml", "serves admin and metrics on custom ports and emits JSON log records", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		admin := get(Default, ctx, name+"-admin", &corev1.Service{})
		Expect(admin.Annotations).To(HaveKeyWithValue("example.com/owner", "data-platform"))
		for _, target := range []struct {
			service, path, token string
			port                 int32
		}{
			{name + "-admin", "/commands/ruok", "\"error\"", 18081},
			{name + "-metrics", "/metrics", "# TYPE", 7001},
		} {
			svc := get(Default, ctx, target.service, &corev1.Service{})
			Expect(svc.Spec.Ports).To(ContainElement(HaveField("Port", target.port)))
			url := "http://" + target.service + clusterDNS + ":" + strconv.Itoa(int(target.port)) + target.path
			Eventually(ctx, func(g Gomega, ctx context.Context) {
				out, err := probe(ctx, url, "-mode", "http")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(out).To(ContainSubstring(target.token))
			}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		}
		pod := get(Default, ctx, name+"-0", &corev1.Pod{})
		Expect(pod.Annotations).To(HaveKeyWithValue("prometheus.io/scrape", "true"))
		Expect(pod.Annotations).To(HaveKeyWithValue("prometheus.io/port", "7001"))
		Expect(pod.Annotations).To(HaveKeyWithValue("prometheus.io/path", "/metrics"))
		logs, err := kubectlWithTimeout(ctx, 30*time.Second, nil, "logs", pod.Name, "-c", "zookeeper", "--tail=100")
		Expect(err).NotTo(HaveOccurred())
		// Some ZooKeeper messages contain unescaped quotes; check for actual JSON
		// records, without assuming the current logback pattern escapes every line.
		record := false
		for line := range strings.SplitSeq(logs, "\n") {
			var entry map[string]string
			if json.Unmarshal([]byte(line), &entry) == nil && entry["ts"] != "" && entry["level"] == "INFO" && entry["msg"] != "" {
				record = true
				break
			}
		}
		Expect(record).To(BeTrue(), "expected at least one JSON INFO record in %s", pod.Name)
	})

	sampleSpec("zk_discovery_metrics_disabled.yaml", "preserves explicit false and exposes neither discovery nor metrics", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		stored := get(Default, ctx, name, &zkapi.ZookeeperCluster{})
		Expect(stored.Spec.Discovery.IsEnabled()).To(BeFalse())
		Expect(stored.Spec.Config.Metrics.IsEnabled()).To(BeFalse())
		Expect(kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name + "-discovery"}, &corev1.ConfigMap{})).To(Satisfy(apierrors.IsNotFound))
		Expect(appliedConfig(ctx, name)).NotTo(ContainSubstring("metricsProvider.className="))
		pod := get(Default, ctx, name+"-0", &corev1.Pod{})
		_, err := probe(ctx, net.JoinHostPort(pod.Status.PodIP, "7000"), "-mode", "tcp-closed")
		Expect(err).NotTo(HaveOccurred())
	})

	sampleSpec("zk_config_tuning.yaml", "starts ZooKeeper with the sample's config and explicit unlimited connections", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		Expect(strings.Split(appliedConfig(ctx, name), "\n")).To(ContainElements(
			"tickTime=1000", "initLimit=20", "syncLimit=10", "maxClientCnxns=0", "globalOutstandingLimit=5000",
			"snapCount=50000", "preAllocSize=131072", "autopurge.snapRetainCount=5", "autopurge.purgeInterval=12",
			"minSessionTimeout=4000", "maxSessionTimeout=40000", "fsync.warningthresholdms=1000",
		))
	})

	sampleSpec("zk_zone_scheduling.yaml", "schedules one member per labelled zone, including a tainted node", func(ctx SpecContext, cr *unstructured.Unstructured) {
		var nodes corev1.NodeList
		Expect(kube.List(ctx, &nodes)).To(Succeed())
		zones := make(map[string]string)
		var dedicated *corev1.Node
		for _, node := range nodes.Items {
			zones[node.Name] = node.Labels["topology.kubernetes.io/zone"]
			if strings.HasSuffix(node.Name, "-worker") {
				dedicated = &node
			}
		}
		Expect(dedicated).NotTo(BeNil())
		_, err := kubectl(ctx, nil, "taint", "node", dedicated.Name, "dedicated=zookeeper:NoSchedule")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := kubectl(ctx, nil, "taint", "node", dedicated.Name, "dedicated:NoSchedule-")
			Expect(err).NotTo(HaveOccurred())
		}, NodeTimeout(30*time.Second))

		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		var occupied []string
		for _, pod := range pods(Default, ctx, name) {
			occupied = append(occupied, zones[pod.Spec.NodeName])
			Expect(pod.Spec.TerminationGracePeriodSeconds).To(Equal(ptr.To(int64(120))))
			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue("kubernetes.io/os", "linux"))
			Expect(pod.Spec.Affinity).NotTo(BeNil())
			Expect(pod.Spec.Affinity.PodAntiAffinity).NotTo(BeNil())
			Expect(pod.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(ContainElement(
				HaveField("PodAffinityTerm.TopologyKey", "kubernetes.io/hostname"),
			))
		}
		Expect(occupied).To(ConsistOf("e2e-zone-1", "e2e-zone-2", "e2e-zone-3"))
	})
})

func production(replicas int32, dataSize, logSize, heap string, minAvailable int) func(SpecContext, *unstructured.Unstructured) {
	return func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, replicas)
		plainRoundTrip(ctx, name)
		pvcs := wantBoundClaims(Default, ctx, name, 2*int(replicas))
		counts := make(map[string]int)
		for _, pvc := range pvcs {
			volume, _, _ := strings.Cut(pvc.Name, "-")
			Expect(volume).To(BeElementOf("data", "datalog"))
			counts[volume]++
			want := map[string]string{"data": dataSize, "datalog": logSize}[volume]
			actual := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
			Expect(actual.Cmp(resource.MustParse(want))).To(BeZero(), "storage request for %s", pvc.Name)
		}
		Expect(counts).To(Equal(map[string]int{"data": int(replicas), "datalog": int(replicas)}))
		Expect(appliedConfig(ctx, name)).To(ContainSubstring("dataLogDir=/datalog\n"))
		checkPDB(ctx, name, minAvailable)
		sts := get(Default, ctx, name, &appsv1.StatefulSet{})
		Expect(sts.Spec.Template.Labels).To(HaveKeyWithValue("team", "data-platform"))
		Expect(sts.Spec.Template.Annotations).To(HaveKeyWithValue("example.com/owner", "data-platform"))
		Expect(sts.Spec.Template.Spec.Containers[0].Env).To(ContainElement(And(
			HaveField("Name", "SERVER_JVMFLAGS"), HaveField("Value", ContainSubstring("-Xms"+heap+" -Xmx"+heap)),
		)))
	}
}

func appliedConfig(ctx context.Context, name string) string {
	GinkgoHelper()
	out, err := kubectl(ctx, nil, "exec", name+"-0", "-c", "zookeeper", "--", "cat", "/data/conf/zoo.cfg")
	Expect(err).NotTo(HaveOccurred())
	return out
}

func checkPDB(ctx context.Context, name string, minAvailable int) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		pdb := get(g, ctx, name, &policyv1.PodDisruptionBudget{})
		g.Expect(pdb.Spec.MinAvailable).NotTo(BeNil())
		g.Expect(pdb.Spec.MinAvailable.IntValue()).To(Equal(minAvailable))
		g.Expect(pdb.Status.ObservedGeneration).To(Equal(pdb.Generation))
		g.Expect(pdb.Status.DesiredHealthy).To(Equal(int32(minAvailable)))
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
}
