package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestCheckBootstrapPVCsAllowsRecordedRecovery(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Status.RecoveryReplicas = 3
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data-zk-0", Namespace: zk.Namespace, Labels: labels,
	}}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pvc).Build()
	r := &ClusterReconciler{Client: kube}
	if err := r.checkBootstrapPVCs(ctx, zk); err != nil {
		t.Fatalf("recorded recovery must allow the cluster's PVCs: %v", err)
	}
	zk.Status.RecoveryReplicas = 0
	if err := r.checkBootstrapPVCs(ctx, zk); err == nil {
		t.Fatal("a PVC without a trusted recovery record must block bootstrap")
	}
}

func TestKeepRunningRevisionRecreatesMissingConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zk := testZk(3)
	zk.UID = "cluster-uid"
	kube := fake.NewClientBuilder().WithScheme(scheme).Build()
	r := &ClusterReconciler{Client: kube}

	sts := testSts(3)
	sts.Spec.Template = corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		build.RevisionAnnotation:   "rev-1",
		build.ConfigHashAnnotation: "hash-1",
	}}}
	res := &build.Resources{
		ConfigMap: &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: build.ConfigMapName(zk), Namespace: zk.Namespace},
			Data:       map[string]string{"zoo.cfg": "desired", "logback.xml": "desired"},
		},
		StatefulSet:  &appsv1.StatefulSet{},
		StaticConfig: &corev1.ConfigMap{},
	}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res); err != nil {
		t.Fatalf("a missing ConfigMap must not block reconciliation: %v", err)
	}
	if res.ConfigMap.Data["zoo.cfg"] != "desired" {
		t.Fatalf("desired config was not kept: %+v", res.ConfigMap.Data)
	}
	if got := res.StatefulSet.Spec.Template.Annotations[build.ConfigHashAnnotation]; got != "hash-1" {
		t.Fatalf("config hash = %q, want the running revision's hash", got)
	}
	if res.StaticConfig != nil {
		t.Fatal("the running template must not publish a new static ConfigMap")
	}
}
