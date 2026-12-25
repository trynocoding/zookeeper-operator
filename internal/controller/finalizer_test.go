package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestShouldDeletePVC(t *testing.T) {
	zk := testZk(3)
	zk.Spec.Storage.Data.ReclaimPolicy = v1alpha1.ReclaimPolicyDelete
	zk.Spec.Storage.TransactionLog = &v1alpha1.StorageVolumeSpec{
		Size:          resource.MustParse("1Gi"),
		ReclaimPolicy: v1alpha1.ReclaimPolicyRetain,
	}

	if !shouldDeletePVC(zk, "data-zk-0") {
		t.Error("data PVC should be deleted when its reclaimPolicy is Delete")
	}
	if shouldDeletePVC(zk, "datalog-zk-0") {
		t.Error("datalog PVC should be retained when its reclaimPolicy is Retain")
	}
	if shouldDeletePVC(zk, "unrelated") {
		t.Error("unrelated PVCs must never be deleted")
	}
}

func TestFinalizerPreservesForeignObjects(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, corev1.AddToScheme, v1alpha1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	zk := testZk(3)
	zk.UID = "test-cluster"
	zk.Finalizers = []string{build.Finalizer}
	zk.Spec.Storage.Data.ReclaimPolicy = v1alpha1.ReclaimPolicyDelete
	sts := testSts(3)
	sts.UID = "not-our-sts"
	sts.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(&metav1.PartialObjectMetadata{
		Name: "foreign", UID: "foreign",
	}, schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"})}
	pvc := &corev1.PersistentVolumeClaim{
		Name: "data-zk-0", Namespace: zk.Namespace, UID: "not-our-pvc", Labels: build.VolumeClaimLabels(zk)}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(zk, sts, pvc).Build()
	r := &ClusterReconciler{Client: kube, Recorder: record.NewFakeRecorder(10)}
	if _, err := r.finalize(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(ctx, client.ObjectKeyFromObject(sts), &appsv1.StatefulSet{}); err != nil {
		t.Fatalf("foreign StatefulSet must remain: %v", err)
	}
	if err := kube.Get(ctx, client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("foreign PVC must remain: %v", err)
	}
}

func TestFinalizerReadsClaimsAndDiscoveryOutsideCache(t *testing.T) {
	ctx := t.Context()
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zk := testZk(1)
	zk.UID = "test-cluster"
	zk.Finalizers = []string{build.Finalizer, "example.org/backup"}
	zk.Spec.Storage.Data.ReclaimPolicy = v1alpha1.ReclaimPolicyDelete
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)
	claim := ownedClaim("data-zk-0", zk.Namespace, labels)
	claim.UID = "claim"
	cm := &corev1.ConfigMap{
		Name: build.DiscoveryConfigMapName(zk), Namespace: zk.Namespace, UID: "discovery",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(zk, v1alpha1.GroupVersion.WithKind("ZookeeperCluster"))},
	}
	live := fake.NewClientBuilder().WithScheme(scheme).WithObjects(zk, claim, cm).Build()
	// Writes reach the API server, but the manager cache has seen neither child.
	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	cached := interceptor.NewClient(live, interceptor.Funcs{
		List: func(ctx context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return empty.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return empty.Get(ctx, key, obj, opts...)
		},
	})
	r := &ClusterReconciler{Client: cached, APIReader: live}
	if err := live.Get(ctx, client.ObjectKeyFromObject(zk), zk); err != nil {
		t.Fatal(err)
	}
	if result, err := r.finalize(ctx, zk); err != nil || result.RequeueAfter == 0 {
		t.Fatalf("must wait for claim deletion, got %+v, %v", result, err)
	}
	if err := live.Get(ctx, client.ObjectKeyFromObject(claim), claim); !apierrors.IsNotFound(err) {
		t.Fatalf("claim not deleted: %v", err)
	}
	if result, err := r.finalize(ctx, zk); err != nil || !result.IsZero() {
		t.Fatalf("finishing deletion: %+v, %v", result, err)
	}
	if err := live.Get(ctx, client.ObjectKeyFromObject(cm), cm); !apierrors.IsNotFound(err) {
		t.Fatalf("discovery not deleted: %v", err)
	}
	if len(zk.Finalizers) != 1 || zk.Finalizers[0] != "example.org/backup" {
		t.Fatalf("unexpected finalizers: %v", zk.Finalizers)
	}
}

func TestCheckOwnershipRejectsUnownedConfigMap(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zk := testZk(3)
	zk.UID = "test-cluster"
	config := &corev1.ConfigMap{Name: build.ConfigMapName(zk), Namespace: zk.Namespace}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(config).Build()
	r := &ClusterReconciler{Client: kube}
	if _, err := r.checkOwnership(ctx, zk, config); err == nil {
		t.Fatal("an existing unowned ConfigMap must not be adopted")
	}
}
