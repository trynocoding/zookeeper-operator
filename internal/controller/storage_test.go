package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestGrowClaimsAndReserveNewOrdinals(t *testing.T) {
	zk := testZk(2)
	zk.UID = "owner"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	zk.Spec.Storage.TransactionLog = &v1alpha1.StorageVolumeSpec{Size: resource.MustParse("1Gi")}
	live := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 1}, "hash")
	builder := fake.NewClientBuilder().WithScheme(testScheme(t))
	for _, tmpl := range live.Spec.VolumeClaimTemplates {
		claim := tmpl.DeepCopy()
		claim.Name += "-zk-0"
		claim.Namespace = zk.Namespace
		claim.Status.Phase = corev1.ClaimBound
		claim.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
		builder.WithObjects(claim)
	}
	r := &ClusterReconciler{Client: builder.Build()}
	zk.Spec.Storage.Data.Size = resource.MustParse("3Gi")
	zk.Spec.Storage.TransactionLog.Size = resource.MustParse("2Gi")
	desired := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 2}, "hash")
	if live.Spec.Template.Annotations[build.RevisionAnnotation] != desired.Spec.Template.Annotations[build.RevisionAnnotation] {
		t.Fatal("PVC size change triggered rollout")
	}
	obs := &observed{sts: live}
	reconcile := func() {
		t.Helper()
		if err := r.reconcileStorage(t.Context(), zk, obs, desired); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	reconcile()
	if obs.storage.Status != metav1.ConditionFalse {
		t.Fatal("request is not actual capacity")
	}
	var list corev1.PersistentVolumeClaimList
	if err := r.List(t.Context(), &list); err != nil || len(list.Items) != 4 {
		t.Fatalf("claims: %d %v", len(list.Items), err)
	}
	for i := range list.Items {
		claim := &list.Items[i]
		want := map[string]string{"data-zk-0": "3Gi", "data-zk-1": "3Gi", "datalog-zk-0": "2Gi", "datalog-zk-1": "2Gi"}[claim.Name]
		if !pvcBelongsTo(zk, claim) || claim.Spec.Resources.Requests.Storage().String() != want {
			t.Fatalf("unexpected claim %s: %v", claim.Name, claim.Spec.Resources)
		}
		claim.Status.Phase = corev1.ClaimBound
		claim.Status.Capacity = claim.Spec.Resources.Requests.DeepCopy()
		if i == 0 {
			claim.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue}}
		}
		if err := r.Status().Update(t.Context(), claim); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	if obs.storage.Reason != "FileSystemResizePending" {
		t.Fatal(obs.storage)
	}
	list.Items[0].Status.Conditions = nil
	if err := r.Status().Update(t.Context(), &list.Items[0]); err != nil {
		t.Fatal(err)
	}
	reconcile()
	if obs.storage.Status != metav1.ConditionTrue {
		t.Fatal(obs.storage)
	}
}

func TestExpansionLeavesForeignAndRetainedClaimsAlone(t *testing.T) {
	zk := testZk(1)
	zk.UID = "owner"
	zk.Spec.Storage.Data.Size = resource.MustParse("5Gi")
	desired := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 1}, "hash")
	builder := fake.NewClientBuilder().WithScheme(testScheme(t))
	for name, uid := range map[string]string{"data-zk-0": "other", "data-zk-1": "owner"} {
		claim := ownedClaim(name, zk.Namespace, map[string]string{build.ClusterUIDLabel: uid})
		claim.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
		builder.WithObjects(claim)
	}
	r := &ClusterReconciler{Client: builder.Build()}
	obs := &observed{sts: desired}
	if err := r.reconcileStorage(t.Context(), zk, obs, desired); err != nil {
		t.Fatal(err)
	}
	if obs.storage.Status == metav1.ConditionTrue {
		t.Fatal("missing trusted PVC reported ready")
	}
	for _, name := range []string{"data-zk-0", "data-zk-1"} {
		var claim corev1.PersistentVolumeClaim
		if err := r.Get(t.Context(), client.ObjectKey{Namespace: zk.Namespace, Name: name}, &claim); err != nil || claim.Spec.Resources.Requests.Storage().String() != "1Gi" {
			t.Fatalf("changed %s: %v", name, err)
		}
	}
}

func TestTopologyReportsActualPlacement(t *testing.T) {
	zk := testZk(3)
	r := &ClusterReconciler{}
	obs := &observed{sts: testSts(3), pods: make([]corev1.Pod, 3)}
	for i, node := range []string{"a", "b", "a"} {
		obs.pods[i].Spec.NodeName = node
	}
	check := func(want bool) {
		t.Helper()
		status := r.computeStatus(zk, obs, nil, v1alpha1.OperationStatus{})
		if meta.IsStatusConditionTrue(status.Conditions, "TopologyReady") != want {
			t.Fatal(status.Conditions)
		}
	}
	check(false)
	obs.pods[2].Spec.NodeName = "c"
	check(true)
}

func TestMissingActiveAndRecoveryClaimsAreNeverReserved(t *testing.T) {
	for _, recovery := range []int32{0, 2} {
		zk := testZk(2)
		zk.UID = "owner"
		zk.Status.RecoveryReplicas = recovery
		zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
		live := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 1}, "hash")
		zk.Spec.Storage.Data.Size = resource.MustParse("5Gi")
		desired := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 2}, "hash")
		r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
		obs := &observed{sts: live}
		if err := r.reconcileStorage(t.Context(), zk, obs, desired); err != nil {
			t.Fatal(err)
		}
		var claims corev1.PersistentVolumeClaimList
		if err := r.List(t.Context(), &claims); err != nil {
			t.Fatal(err)
		}
		if obs.storage.Status != metav1.ConditionFalse || (recovery == 0 && (len(claims.Items) != 1 || claims.Items[0].Name != "data-zk-1")) || (recovery != 0 && len(claims.Items) != 0) {
			t.Fatalf("recovery=%d claims=%v storage=%v", recovery, claims.Items, obs.storage)
		}
	}
}

func TestStorageObservationAcrossGenerations(t *testing.T) {
	zk := testZk(1)
	zk.Generation = 1
	r := &ClusterReconciler{}
	obs := &observed{storage: &metav1.Condition{Type: ConditionStorageReady, Status: metav1.ConditionTrue, ObservedGeneration: 1, Reason: "CapacityReady"}}
	zk.Status = r.computeStatus(zk, obs, nil, zk.Status.Operation)
	obs.storage = nil
	check := func(want metav1.ConditionStatus) {
		t.Helper()
		zk.Status = r.computeStatus(zk, obs, nil, zk.Status.Operation)
		c := meta.FindStatusCondition(zk.Status.Conditions, ConditionStorageReady)
		if c == nil || c.Status != want || c.ObservedGeneration != zk.Generation {
			t.Fatalf("storage=%v want %s at generation %d", c, want, zk.Generation)
		}
	}
	check(metav1.ConditionTrue)
	zk.Generation++
	check(metav1.ConditionUnknown)
	obs.storage = &metav1.Condition{Type: ConditionStorageReady, Status: metav1.ConditionFalse, ObservedGeneration: 2, Reason: "WaitingForCapacity"}
	check(metav1.ConditionFalse)
	obs.storage = nil
	check(metav1.ConditionFalse)
	progress := meta.FindStatusCondition(zk.Status.Conditions, ConditionProgressing)
	if progress == nil || progress.Status != metav1.ConditionTrue || progress.Reason != "WaitingForCapacity" {
		t.Fatalf("progress lost the pending capacity observation: %v", progress)
	}
	zk.Spec.Operation.Stopped = true
	status := r.computeStatus(zk, obs, nil, zk.Status.Operation)
	if meta.FindStatusCondition(status.Conditions, ConditionStorageReady) != nil {
		t.Fatal(status.Conditions)
	}
}

func TestExpansionRejectsSameNameReplacement(t *testing.T) {
	zk := testZk(1)
	zk.UID = "owner"
	zk.Spec.Storage.Data.Size = resource.MustParse("5Gi")
	desired := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 1}, "hash")
	old := ownedClaim("data-zk-0", zk.Namespace, map[string]string{build.ClusterUIDLabel: "owner"})
	old.UID, old.ResourceVersion = "first", "10"
	old.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	replacement := old.DeepCopy()
	replacement.UID, replacement.ResourceVersion = "second", "12"
	replacement.Labels[build.ClusterUIDLabel] = "other"
	// The List returned the first PVC, but Patch reaches its replacement.
	r := &ClusterReconciler{APIReader: fake.NewClientBuilder().WithObjects(old).Build(), Client: fake.NewClientBuilder().WithObjects(replacement).Build()}
	obs := &observed{sts: desired}
	if err := r.reconcileStorage(t.Context(), zk, obs, desired); !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict, got %v", err)
	}
	r.APIReader = r.Client
	if err := r.reconcileStorage(t.Context(), zk, obs, desired); err != nil || obs.storage.Status != metav1.ConditionFalse {
		t.Fatalf("replacement trusted: %v %v", obs.storage, err)
	}
	var got corev1.PersistentVolumeClaim
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(old), &got); err != nil || got.UID != "second" || got.Spec.Resources.Requests.Storage().String() != "1Gi" {
		t.Fatalf("replacement changed: %v %v", got, err)
	}
}
