package controller

import (
	"context"
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

type confirmCounter struct {
	ensemble.Client
	calls int
}

func (c *confirmCounter) ConfirmConfig(context.Context, int64) error {
	c.calls++
	return nil
}

func TestManualApprovalBlocksShrinkConfirmation(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, policyv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Generation = 2
	zk.Spec.Upgrade.Strategy = v1alpha1.UpgradeStrategyManual
	kube := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(zk).WithObjects(zk).Build()
	r := &ClusterReconciler{Client: kube, Scheme: scheme, ClusterDomain: "cluster.local"}

	obs := healthyObserved()
	obs.sts.Spec.Template.Annotations = map[string]string{build.RevisionAnnotation: "old"}
	confirm := &confirmCounter{}
	obs.client = confirm
	res := &build.Resources{
		ConfigHash: "h",
		StatefulSet: &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{
			Annotations: map[string]string{build.RevisionAnnotation: "new"},
		}}},
	}

	if _, err := r.applyPlan(t.Context(), zk, obs, plannedAction{kind: actionShrink, stsReplicas: 2}, false, res, 2, "new"); err != nil {
		t.Fatal(err)
	}
	if confirm.calls != 0 {
		t.Fatalf("ConfirmConfig called %d times before manual approval", confirm.calls)
	}
	var got v1alpha1.ZookeeperCluster
	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(zk), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Operation.Phase != v1alpha1.OperationPhaseWaitingForApproval || got.Status.Operation.PlanHash == "" {
		t.Fatalf("operation = %+v, want WaitingForApproval with plan hash", got.Status.Operation)
	}
}

func TestFailWithProtectionRaisesDisruptionBudget(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, policyv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Generation = 2
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(zk).Build()
	r := &ClusterReconciler{Client: kube, Scheme: scheme, ClusterDomain: "cluster.local"}
	obs := &observed{sts: &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](3)}}}

	if _, err := r.failWithProtection(t.Context(), zk, obs, 3, errors.New("configuration failed")); err == nil {
		t.Fatal("expected the original failure to be returned")
	}

	var pdb policyv1.PodDisruptionBudget
	if err := kube.Get(t.Context(), client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &pdb); err != nil {
		t.Fatalf("read disruption budget: %v", err)
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 3 {
		t.Fatalf("minAvailable = %v, want 3", pdb.Spec.MinAvailable)
	}
}
