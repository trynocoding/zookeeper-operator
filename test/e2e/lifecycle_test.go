package e2e

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	zkapi "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

var _ = Describe("Sample lifecycle operations", Serial, func() {
	sampleSpec("zk_single_node_dev.yaml", "uses emptyDir and requires downtime opt-in to restart its only voter", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 1)
		plainRoundTrip(ctx, name)
		checkPDB(ctx, name, 1)
		pod := get(Default, ctx, name+"-0", &corev1.Pod{})
		Expect(pod.Spec.Volumes).To(ContainElement(And(HaveField("Name", "data"), HaveField("EmptyDir", Not(BeNil())))))
		Expect(claims(Default, ctx, name)).To(BeEmpty())
		old := podUIDs(Default, ctx, name)
		patch(ctx, name, `{"spec":{"config":{"initLimit":12}}}`)
		Eventually(ctx, func(g Gomega, ctx context.Context) {
			current := get(g, ctx, name, &zkapi.ZookeeperCluster{})
			condition(g, current, "Progressing", metav1.ConditionTrue)
			g.Expect(current.Status.Operation.Message).To(ContainSubstring("quorum headroom"))
		}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
		Expect(podUIDs(Default, ctx, name)).To(Equal(old))
		patch(ctx, name, `{"metadata":{"annotations":{"zookeeper.operator.io/allow-downtime-restart":"true"}}}`)
		waitRoll(ctx, name, old)
		Expect(appliedConfig(ctx, name)).To(ContainSubstring("initLimit=12\n"))
	})

	sampleSpec("zk_manual_upgrade.yaml", "keeps serving until the current plan hash is approved", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		old := podUIDs(Default, ctx, name)
		patch(ctx, name, `{"spec":{"config":{"initLimit":12}}}`)
		staleHash := approvalPlan(ctx, name)
		patch(ctx, name, `{"spec":{"config":{"initLimit":13}}}`)
		currentHash := approvalPlan(ctx, name)
		Expect(currentHash).NotTo(Equal(staleHash))
		approve := func(hash string) {
			patch(ctx, name, fmt.Sprintf(`{"metadata":{"annotations":{"zookeeper.operator.io/approve-upgrade":%q}}}`, hash))
		}
		approve(staleHash)
		Consistently(ctx, func(g Gomega, ctx context.Context) {
			current := get(g, ctx, name, &zkapi.ZookeeperCluster{})
			g.Expect(current.Status.Operation.Phase).To(Equal(zkapi.OperationPhaseWaitingForApproval))
			g.Expect(current.Status.Operation.PlanHash).To(Equal(currentHash))
			g.Expect(podUIDs(g, ctx, name)).To(Equal(old))
		}).WithTimeout(8 * time.Second).WithPolling(poll).Should(Succeed())
		approve(currentHash)
		waitRoll(ctx, name, old)
		Expect(appliedConfig(ctx, name)).To(ContainSubstring("initLimit=13\n"))
		readPersistedValue(ctx, name)
	})

	sampleSpec("zk_paused.yaml", "does not start while paused and holds queued changes until resumed", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitPaused(ctx, name)
		Expect(kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &appsv1.StatefulSet{})).To(Satisfy(apierrors.IsNotFound))
		patch(ctx, name, `{"spec":{"operation":{"paused":false}}}`)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		old := podUIDs(Default, ctx, name)
		before := get(Default, ctx, name, &appsv1.StatefulSet{}).Spec.Template.Annotations[revision]
		patch(ctx, name, `{"spec":{"operation":{"paused":true},"config":{"initLimit":12}}}`)
		waitPaused(ctx, name)
		Consistently(ctx, func(g Gomega, ctx context.Context) {
			g.Expect(podUIDs(g, ctx, name)).To(Equal(old))
			g.Expect(get(g, ctx, name, &appsv1.StatefulSet{}).Spec.Template.Annotations).To(HaveKeyWithValue(revision, before))
		}).WithTimeout(6 * time.Second).WithPolling(poll).Should(Succeed())
		patch(ctx, name, `{"spec":{"operation":{"paused":false}}}`)
		waitRoll(ctx, name, old)
		Expect(appliedConfig(ctx, name)).To(ContainSubstring("initLimit=12\n"))
		readPersistedValue(ctx, name)
	})

	sampleSpec("zk_stopped.yaml", "records membership, keeps volumes, and recovers data on restart", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitStopped(ctx, name)
		Expect(kube.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &appsv1.StatefulSet{})).To(Satisfy(apierrors.IsNotFound))
		patch(ctx, name, `{"spec":{"operation":{"stopped":false}}}`)
		waitMembers(ctx, name, 3)
		plainRoundTrip(ctx, name)
		before := claimUIDs(ctx, name, 3)
		discoveryUID := get(Default, ctx, name+"-discovery", &corev1.ConfigMap{}).UID
		secretUID := get(Default, ctx, name+"-superuser", &corev1.Secret{}).UID

		patch(ctx, name, `{"spec":{"operation":{"stopped":true}}}`)
		waitStopped(ctx, name)
		current := get(Default, ctx, name, &zkapi.ZookeeperCluster{})
		Expect(current.Status.RecoveryReplicas).To(Equal(int32(3)))
		Expect(current.Status.RecoveryVersion).NotTo(BeEmpty())
		Expect(get(Default, ctx, name, &appsv1.StatefulSet{}).Spec.Replicas).To(Equal(ptr.To(int32(0))))
		Expect(claimUIDs(ctx, name, 3)).To(Equal(before))
		Expect(get(Default, ctx, name+"-discovery", &corev1.ConfigMap{}).UID).To(Equal(discoveryUID))
		Expect(get(Default, ctx, name+"-superuser", &corev1.Secret{}).UID).To(Equal(secretUID))

		patch(ctx, name, `{"spec":{"operation":{"stopped":false}}}`)
		waitMembers(ctx, name, 3)
		Expect(get(Default, ctx, name, &zkapi.ZookeeperCluster{}).Status.RecoveryReplicas).To(BeZero())
		Expect(claimUIDs(ctx, name, 3)).To(Equal(before))
		readPersistedValue(ctx, name)
	})

	sampleSpec("zk_storage_delete.yaml", "keeps both volume types during scale-down but deletes them on CR deletion", func(ctx SpecContext, cr *unstructured.Unstructured) {
		name := create(ctx, cr)
		waitMembers(ctx, name, 3)
		before := claimUIDs(ctx, name, 6)
		scale(ctx, name, 1)
		waitMembers(ctx, name, 1)
		Expect(claimUIDs(ctx, name, 6)).To(Equal(before))
		deleteCluster(ctx, name)
		Expect(claims(Default, ctx, name)).To(BeEmpty(), "Delete policy should remove claims before finalization")
	})
})

func approvalPlan(ctx context.Context, name string) string {
	GinkgoHelper()
	var hash string
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		cr := get(g, ctx, name, &zkapi.ZookeeperCluster{})
		condition(g, cr, "Progressing", metav1.ConditionTrue)
		g.Expect(cr.Status.Operation.Phase).To(Equal(zkapi.OperationPhaseWaitingForApproval))
		g.Expect(cr.Status.Operation.PlanHash).NotTo(BeEmpty())
		hash = cr.Status.Operation.PlanHash
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
	return hash
}

func waitPaused(ctx context.Context, name string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		cr := get(g, ctx, name, &zkapi.ZookeeperCluster{})
		g.Expect(condition(g, cr, "Progressing", metav1.ConditionTrue).Reason).To(Equal("ReconciliationPaused"))
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Succeed())
}

func waitStopped(ctx context.Context, name string) {
	GinkgoHelper()
	Eventually(ctx, func(g Gomega, ctx context.Context) {
		cr := get(g, ctx, name, &zkapi.ZookeeperCluster{})
		g.Expect(condition(g, cr, "Available", metav1.ConditionFalse).Reason).To(Equal("Stopped"))
		g.Expect(cr.Status.ReadyReplicas).To(BeZero())
		g.Expect(pods(g, ctx, name)).To(BeEmpty())
	}).WithTimeout(settle).WithPolling(poll).Should(Succeed())
}

func claimUIDs(ctx context.Context, name string, n int) map[string]string {
	GinkgoHelper()
	volumes := make(map[string]string)
	for _, pvc := range wantBoundClaims(Default, ctx, name, n) {
		volumes[pvc.Name] = string(pvc.UID)
	}
	return volumes
}

func readPersistedValue(ctx context.Context, name string) {
	GinkgoHelper()
	Eventually(ctx, func(ctx context.Context) (string, error) {
		return probe(ctx, name+"-client"+clusterDNS+":2181", "-mode", "check")
	}).WithTimeout(time.Minute).WithPolling(poll).Should(Equal("0"))
}
