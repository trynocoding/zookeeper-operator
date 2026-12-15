package e2e

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

const gracefulTimeout = 12 * time.Minute

func readyMember(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func expectPDBDenial(ctx context.Context, pod *corev1.Pod) {
	GinkgoHelper()
	Expect(pod.DeletionTimestamp).To(BeNil())
	Expect(readyMember(pod)).To(BeTrue(), "expected %s to be Ready", pod.Name)
	err := kube.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
		ObjectMeta:    fixtureMetadata(pod.Name),
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}},
	})
	Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "expected HTTP 429 for %s, got %v", pod.Name, err)
	Expect(apierrors.HasStatusCause(err, policyv1.DisruptionBudgetCause)).To(BeTrue(), "expected a PDB denial for %s, got %v", pod.Name, err)
}

func expectPreStop(pod *corev1.Pod, seconds int) {
	GinkgoHelper()
	hook := pod.Spec.Containers[0].Lifecycle
	if seconds == 0 {
		Expect(hook).To(BeNil())
		return
	}
	Expect(hook).NotTo(BeNil())
	Expect(hook.PreStop).NotTo(BeNil())
	Expect(hook.PreStop.Exec).NotTo(BeNil())
	Expect(hook.PreStop.Exec.Command).To(Equal([]string{"sleep", fmt.Sprint(seconds)}))
}

var _ = Describe("Client continuity", Serial, func() {
	It("keeps the session, ephemeral node and watch through disruption and membership changes", Label("graceful"), SpecTimeout(gracefulTimeout), func(ctx SpecContext) {
		name := create(ctx, readSample("zk_v1alpha1_zookeepercluster.yaml"))
		waitMembers(ctx, name, 3)
		endpoint := name + "-client" + clusterDNS + ":2181"
		_, err := probe(ctx, endpoint, "-mode", "init")
		Expect(err).NotTo(HaveOccurred())
		stop := startWriterMode(ctx, endpoint, "lifecycle", gracefulTimeout)
		Eventually(ctx, func(ctx context.Context) (string, error) { return probe(ctx, endpoint, "-mode", "check") }).WithTimeout(time.Minute).WithPolling(poll).ShouldNot(Equal("0"))

		for _, role := range []zkapi.MemberRole{zkapi.MemberRoleFollower, zkapi.MemberRoleLeader} {
			By("deleting a synchronized " + string(role))
			var victim *corev1.Pod
			for _, m := range get(Default, ctx, name, &zkapi.ZookeeperCluster{}).Status.Members {
				if m.Role == role {
					victim = get(Default, ctx, m.PodName, &corev1.Pod{})
					break
				}
			}
			Expect(victim).NotTo(BeNil())
			expectPreStop(victim, 5)
			Expect(kube.Delete(ctx, victim, client.Preconditions{UID: &victim.UID})).To(Succeed())
			Eventually(ctx, func(g Gomega, ctx context.Context) {
				pod := get(g, ctx, victim.Name, &corev1.Pod{})
				g.Expect(pod.UID).NotTo(Equal(victim.UID))
				g.Expect(pod.Status.Conditions).To(ContainElement(And(HaveField("Type", corev1.PodReady), HaveField("Status", corev1.ConditionTrue))))
			}).WithTimeout(settle).WithPolling(poll).Should(Succeed())
			waitMembers(ctx, name, 3)
		}
		for _, delay := range []int{0, 10} {
			By(fmt.Sprintf("rolling all members to a %ds delay", delay))
			old := podUIDs(Default, ctx, name)
			patch(ctx, name, fmt.Sprintf(`{"spec":{"scheduling":{"preStopDelaySeconds":%d}}}`, delay))
			if delay == 0 {
				var other *corev1.Pod
				Eventually(ctx, func(g Gomega, ctx context.Context) {
					other = nil
					terminating := 0
					for _, p := range pods(g, ctx, name) {
						if p.DeletionTimestamp != nil {
							terminating++
						} else if old[p.Name] == string(p.UID) && readyMember(&p) {
							other = &p
						}
					}
					g.Expect(terminating).To(Equal(1))
					g.Expect(other).NotTo(BeNil())
				}).WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(Succeed())
				expectPDBDenial(ctx, other)
			}
			waitRoll(ctx, name, old)
			for _, pod := range pods(Default, ctx, name) {
				expectPreStop(&pod, delay)
			}
		}
		scale(ctx, name, 5)
		waitMembers(ctx, name, 5)
		scale(ctx, name, 3)
		waitMembers(ctx, name, 3)
		expected := stop(ctx)
		value, err := probe(ctx, endpoint, "-mode", "check")
		Expect(err).NotTo(HaveOccurred())
		Expect(value).To(Equal(expected))
	})
})
