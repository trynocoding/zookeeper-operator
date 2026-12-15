package e2e

import (
	"context"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

const shrinkFault = `apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: zk-shrink-fault
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
      - apiGroups: ["apps"]
        apiVersions: ["v1"]
        operations: ["UPDATE"]
        resources: ["statefulsets"]
  validations:
    - expression: "object.metadata.name != 'zk' || object.metadata.namespace != 'default' || object.spec.replicas == oldObject.spec.replicas"
      message: "zk-shrink-fault: StatefulSet replica update withheld"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: zk-shrink-fault
spec:
  policyName: zk-shrink-fault
  validationActions: [Deny]
`

const shrinkDenial = "zk-shrink-fault: StatefulSet replica update withheld"

var _ = Describe("Membership fault recovery", Serial, func() {
	It("resumes StatefulSet shrink after a committed member removal and loss of the leader", Label("shrink-recovery"), SpecTimeout(8*time.Minute), func(ctx context.Context) {
		name := create(ctx, readSample("zk_v1alpha1_zookeepercluster.yaml"))
		waitMembers(ctx, name, 3)
		beforeClaims := claimUIDs(ctx, name, 3)
		endpoint := name + "-client" + clusterDNS + ":2181"
		observer := name + "-0." + name + "-headless" + clusterDNS + ":2181"
		_, err := probe(ctx, endpoint, "-mode", "init")
		Expect(err).NotTo(HaveOccurred())
		cfg, err := readEnsembleConfig(ctx, observer)
		Expect(err).NotTo(HaveOccurred())
		beforeVersion := cfg.Version
		Expect(cfg.Members).To(HaveLen(3))

		By("withholding the StatefulSet update after ZooKeeper receives the member change")
		_, err = kubectl(ctx, strings.NewReader(shrinkFault), "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred())
		allowResize := func(ctx context.Context) {
			_, err := kubectl(ctx, nil, "delete", "validatingadmissionpolicybinding/zk-shrink-fault", "validatingadmissionpolicy/zk-shrink-fault", "--ignore-not-found")
			Expect(err).NotTo(HaveOccurred())
		}
		DeferCleanup(allowResize)
		Eventually(ctx, func(ctx context.Context) string {
			_, err := kubectl(ctx, nil, "patch", "statefulset/"+name, "--dry-run=server", "--type=merge", "-p", `{"spec":{"replicas":2}}`)
			if err == nil {
				return ""
			}
			return err.Error()
		}).WithTimeout(time.Minute).WithPolling(poll).Should(ContainSubstring(shrinkDenial))
		stopWriter := startWriter(ctx, endpoint)
		scale(ctx, name, 2)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			cfg, err := readEnsembleConfig(ctx, observer)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(cfg.Version).NotTo(Equal(beforeVersion))
			g.Expect(cfg.Members).To(HaveLen(2))
			g.Expect(cfg.Members[0].ID).To(Equal(int32(1)))
			g.Expect(cfg.Members[1].ID).To(Equal(int32(2)))
			g.Expect(get(g, ctx, name, &appsv1.StatefulSet{}).Spec.Replicas).To(Equal(ptr.To(int32(3))))
			current := get(g, ctx, name, &zkapi.ZookeeperCluster{})
			g.Expect(current.Status.Operation.Phase).To(Equal(zkapi.OperationPhaseFailed))
			g.Expect(current.Status.Operation.Message).To(ContainSubstring(shrinkDenial))
		}).WithTimeout(90 * time.Second).WithPolling(poll).Should(Succeed())
		committed, err := readEnsembleConfig(ctx, observer)
		Expect(err).NotTo(HaveOccurred())
		fmt.Fprintf(GinkgoWriter, "%s committed membership [1,2] at version %x, StatefulSet remains at 3 replicas\n",
			time.Now().UTC().Format(time.RFC3339Nano), committed.Version)

		By("denying an external voter eviction during the unfinished shrink")
		voter := get(Default, ctx, name+"-0", &corev1.Pod{})
		expectPDBDenial(ctx, voter)

		By("recreating the removed ordinal before the StatefulSet can shrink")
		removed := get(Default, ctx, name+"-2", &corev1.Pod{})
		Expect(kube.Delete(ctx, removed, client.Preconditions{UID: &removed.UID})).To(Succeed())
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			replacement := get(g, ctx, removed.Name, &corev1.Pod{})
			g.Expect(replacement.UID).NotTo(Equal(removed.UID))
			g.Expect(replacement.Status.Phase).To(Equal(corev1.PodRunning))
			cfg, err := readEnsembleConfig(ctx, observer)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(cfg.Version).To(Equal(committed.Version))
			g.Expect(cfg.Members).To(HaveLen(2))
		}).WithTimeout(90 * time.Second).WithPolling(poll).Should(Succeed())

		By("replacing the leader while the replica update remains blocked")
		holder := func(ctx context.Context) (string, error) {
			return kubectl(ctx, nil, "-n", "zookeeper-operator-system", "get", "lease/zookeeper-operator.zookeeper.operator.io", "-o", "jsonpath={.spec.holderIdentity}")
		}
		oldLeader, err := holder(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(oldLeader).NotTo(BeEmpty())
		oldPod, _, ok := strings.Cut(oldLeader, "_")
		Expect(ok).To(BeTrue())
		fmt.Fprintf(GinkgoWriter, "%s deleting %s after commit and before shrink\n", time.Now().UTC().Format(time.RFC3339Nano), oldLeader)
		_, err = kubectl(ctx, nil, "-n", "zookeeper-operator-system", "delete", "pod/"+oldPod, "--force", "--grace-period=0", "--wait=false")
		Expect(err).NotTo(HaveOccurred())
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			leader, err := holder(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(leader).NotTo(BeEmpty())
			g.Expect(leader).NotTo(Equal(oldLeader))
			newPod, _, ok := strings.Cut(leader, "_")
			g.Expect(ok).To(BeTrue())
			log, err := kubectl(ctx, nil, "-n", "zookeeper-operator-system", "logs", "pod/"+newPod, "--tail=100")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(log).To(ContainSubstring(shrinkDenial))
		}).WithTimeout(100 * time.Second).WithPolling(poll).Should(Succeed())
		stillCommitted, err := readEnsembleConfig(ctx, observer)
		Expect(err).NotTo(HaveOccurred())
		Expect(stillCommitted.Version).To(Equal(committed.Version))
		Expect(get(Default, ctx, name, &appsv1.StatefulSet{}).Spec.Replicas).To(Equal(ptr.To(int32(3))))

		By("resuming from the committed configuration without another reconfiguration")
		allowResize(ctx)
		waitMembers(ctx, name, 2)
		after, err := readEnsembleConfig(ctx, observer)
		Expect(err).NotTo(HaveOccurred())
		Expect(after.Version).To(Equal(committed.Version))
		Expect(claimUIDs(ctx, name, 3)).To(Equal(beforeClaims))
		expected := stopWriter(ctx)
		value, err := probe(ctx, endpoint, "-mode", "check")
		Expect(err).NotTo(HaveOccurred())
		Expect(value).To(Equal(expected))
		fmt.Fprintf(GinkgoWriter, "%s StatefulSet reached 2 replicas, version %x and 3 PVC UIDs preserved, read back %s\n",
			time.Now().UTC().Format(time.RFC3339Nano), after.Version, value)
	})
})

func readEnsembleConfig(ctx context.Context, endpoint string) (*ensemble.Config, error) {
	value, err := probe(ctx, endpoint, "-mode", "config")
	if err != nil {
		return nil, err
	}
	return ensemble.ParseConfig(value)
}
