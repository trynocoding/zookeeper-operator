package controller

import (
	"context"
	"crypto/tls"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func testConcurrentFinalizers(t *testing.T, r *ClusterReconciler) {
	ctx := t.Context()
	zk := testZk(1)
	zk.Name = "concurrent-finalizers"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	if err := r.Create(ctx, zk); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(zk)
	// Simulate another controller changing the list after our cached read.
	addOther := func(name string) {
		t.Helper()
		other := zk.DeepCopy()
		other.Finalizers = append(other.Finalizers, name)
		if err := r.Update(ctx, other); err != nil {
			t.Fatal(err)
		}
	}
	addOther("example.org/backup")
	if _, err := r.ensureFinalizer(ctx, zk); !apierrors.IsConflict(err) {
		t.Fatalf("stale add must conflict, got %v", err)
	}
	if err := r.Get(ctx, key, zk); err != nil {
		t.Fatal(err)
	}
	if added, err := r.ensureFinalizer(ctx, zk); err != nil || !added || !slices.Contains(zk.Finalizers, build.Finalizer) {
		t.Fatalf("retry add: finalizers=%v err=%v", zk.Finalizers, err)
	}
	addOther("example.org/archive")
	if err := r.removeFinalizer(ctx, zk); !apierrors.IsConflict(err) {
		t.Fatalf("stale removal must conflict, got %v", err)
	}
	if err := r.Get(ctx, key, zk); err != nil {
		t.Fatal(err)
	}
	if err := r.removeFinalizer(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(zk.Finalizers, []string{"example.org/backup", "example.org/archive"}) {
		t.Fatalf("other controllers' finalizers changed: %v", zk.Finalizers)
	}
}

// Keep the committed configuration fixed while Kubernetes starts a second Pod.
type singleVoter struct {
	ensemble.Client
	obs *observed
}

func (s singleVoter) Config(context.Context) (*ensemble.Config, error) { return s.obs.config, nil }
func (s singleVoter) Status(context.Context, []ensemble.PodRef) ([]ensemble.MemberStatus, error) {
	return s.obs.members, nil
}
func (s singleVoter) Close() error { return nil }

func testJoinBudget(t *testing.T, base *ClusterReconciler) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	r := *base
	r.Recorder = record.NewFakeRecorder(10)
	zk := testZk(1)
	zk.Name = "join-budget"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	zk.Spec.Storage.Data.Ephemeral = true
	must(r.Create(ctx, zk))
	key := client.ObjectKeyFromObject(zk)
	obs := planObserved(&r, zk, 1, 1, 1)
	r.newEnsembleClient = func(context.Context, []string, operatorCredential, bool, int32, *tls.Config) (ensemble.Client, error) {
		return singleVoter{obs: obs}, nil
	}
	reconcile := func() ctrl.Result {
		t.Helper()
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		must(err)
		must(r.Get(ctx, key, zk))
		return result
	}
	reconcile() // finalizer
	reconcile() // bootstrap
	sts := &appsv1.StatefulSet{}
	expectReplicas := func(want int32) {
		t.Helper()
		must(r.Get(ctx, key, sts))
		if got := statefulReplicas(sts); got != want {
			t.Fatalf("StatefulSet target = %d, want %d", got, want)
		}
	}
	// envtest runs neither the StatefulSet nor the disruption controller.
	createReady := func(ordinal int32, ip string) *corev1.Pod {
		t.Helper()
		pod := &corev1.Pod{
			Name: build.PodName(zk, ordinal), Namespace: zk.Namespace,
			Labels: sts.Spec.Template.Labels, Annotations: sts.Spec.Template.Annotations,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
			Spec:            sts.Spec.Template.Spec,
		}
		must(r.Create(ctx, pod))
		pod.Status = readyPod(pod.Name, "").Status
		pod.Status.PodIP = ip
		must(r.Status().Update(ctx, pod))
		return pod
	}
	pdb := &policyv1.PodDisruptionBudget{}
	ackBudget := func(ready int32) {
		t.Helper()
		must(r.Get(ctx, key, pdb))
		floor := pdb.Spec.MinAvailable.IntVal
		pdb.Status = policyv1.PodDisruptionBudgetStatus{
			ObservedGeneration: pdb.Generation, ExpectedPods: ready, CurrentHealthy: ready,
			DesiredHealthy: floor, DisruptionsAllowed: max(ready-floor, 0),
		}
		must(r.Status().Update(ctx, pdb))
	}
	expectReplicas(1)
	voter := createReady(0, "10.20.30.1")
	reconcile()
	expectStable := func() {
		t.Helper()
		result := reconcile()
		if result.RequeueAfter < requeueStable || result.RequeueAfter >= 2*requeueStable ||
			!meta.IsStatusConditionTrue(zk.Status.Conditions, ConditionAvailable) {
			t.Errorf("expected healthy periodic observation, got %+v, %+v", result, zk.Status.Conditions)
		}
	}
	expectStable()
	// Lose only the management probe. The Pod remains Ready throughout.
	members := obs.members
	obs.members = nil
	if result := reconcile(); result.RequeueAfter != requeueNormal || !meta.IsStatusConditionTrue(zk.Status.Conditions, ConditionDegraded) {
		t.Fatalf("expected degraded status and faster retry, got %+v, %+v", result, zk.Status.Conditions)
	}
	obs.members = members
	expectStable()
	ackBudget(1)
	zk.Spec.Replicas = 3
	must(r.Update(ctx, zk))
	reconcile() // record PendingJoin
	reconcile() // publish the new budget before increasing replicas
	expectReplicas(1)
	must(r.Get(ctx, key, pdb))
	if pdb.Spec.MinAvailable.IntVal != 2 || pdb.Status.ObservedGeneration == pdb.Generation {
		t.Fatalf("expected pending budget for the next ordinal: %+v", pdb)
	}
	reconcile() // the old status still reports zero allowed disruptions
	expectReplicas(1)
	ackBudget(1)
	reconcile()
	expectReplicas(2)
	createReady(1, "10.20.30.2")
	ackBudget(2)
	// No intervening reconciliation: the old voter must already be protected.
	err := r.SubResource("eviction").Create(ctx, voter, &policyv1.Eviction{
		Name: voter.Name, Namespace: voter.Namespace,
		DeleteOptions: &metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}},
	})
	if !apierrors.IsTooManyRequests(err) {
		t.Fatalf("expected the only voter to be protected, got %v", err)
	}
}

func TestDialPassesAuthenticationAndTLS(t *testing.T) {
	want := operatorCredential{username: "operator", password: "test"}
	config := &tls.Config{ServerName: "zk.example"}
	for _, sasl := range []bool{false, true} {
		called := false
		r := ClusterReconciler{newEnsembleClient: func(_ context.Context, endpoints []string, got operatorCredential, enabled bool, port int32, transport *tls.Config) (ensemble.Client, error) {
			called = true
			if got != want || enabled != sasl || port != 8080 || transport != config || !slices.Equal(endpoints, []string{"zk:2282"}) {
				t.Error("connection parameters changed")
			}
			return nil, nil
		}}
		if _, err := r.dial(t.Context(), []string{"zk:2282"}, want, sasl, 8080, config); err != nil || !called {
			t.Fatal(err)
		}
	}
}
