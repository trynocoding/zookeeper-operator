package controller

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestTemplateUsesDigestRejectsDuplicateOverride(t *testing.T) {
	const prefix = "-Dzookeeper.DigestAuthenticationProvider.superDigest="
	template := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: build.ZookeeperContainerName,
		Env: []corev1.EnvVar{{
			Name:  "SERVER_JVMFLAGS",
			Value: prefix + "super:original " + prefix + "super:override",
		}},
	}}}}
	if templateUsesDigest(template, "super:original") {
		t.Fatal("a duplicate superDigest override must invalidate the template check")
	}
}

func TestResizeOperationLabelsStopWithoutScaleUp(t *testing.T) {
	zk := testZk(3)
	zk.Spec.Operation.Stopped = true
	stopped := resizeOperation(zk, plannedAction{kind: actionResize, stsReplicas: 0}, v1alpha1.OperationStatus{})
	if stopped.Type != v1alpha1.OperationTypeNone || stopped.Phase != v1alpha1.OperationPhaseScaling ||
		stopped.Message != "scaling down to zero" {
		t.Fatalf("stop resize operation = %+v", stopped)
	}

	zk.Spec.Operation.Stopped = false
	resize := resizeOperation(zk, plannedAction{kind: actionResize, stsReplicas: 2}, v1alpha1.OperationStatus{})
	if resize.Type != v1alpha1.OperationTypeScaleUp || resize.Phase != v1alpha1.OperationPhaseScaling ||
		resize.Message != "waiting for StatefulSet to reach 2 replicas" {
		t.Fatalf("scale-up resize operation = %+v", resize)
	}
}

func TestWaitOperationPreservesActiveOperation(t *testing.T) {
	started := metav1.Now()
	op := v1alpha1.OperationStatus{
		Type:      v1alpha1.OperationTypeUpgrade,
		Phase:     v1alpha1.OperationPhaseRolling,
		Message:   "restarting pod zk-0",
		Progress:  "1/3",
		PlanHash:  "abc123",
		StartedAt: &started,
	}
	got := waitOperation(op, "waiting for all committed voters to synchronize")
	if got.Type != op.Type || got.Phase != op.Phase || got.PlanHash != op.PlanHash ||
		got.StartedAt != op.StartedAt || got.Progress != op.Progress {
		t.Fatalf("wait cleared active operation: %+v", got)
	}
	if got.Message != "waiting for all committed voters to synchronize" {
		t.Fatalf("message = %q", got.Message)
	}

	idle := waitOperation(v1alpha1.OperationStatus{}, "waiting")
	if idle.Type != v1alpha1.OperationTypeNone || idle.Phase != v1alpha1.OperationPhasePlanning {
		t.Fatalf("idle operation = %+v", idle)
	}
}

func TestSettleOperationClearsRecoveredFailure(t *testing.T) {
	op := settleOperation(v1alpha1.OperationStatus{
		Phase:   v1alpha1.OperationPhaseFailed,
		Message: "building resources: config.extra key is reserved",
	})
	if op.Phase != v1alpha1.OperationPhaseCompleted {
		t.Fatalf("phase = %q, want %q", op.Phase, v1alpha1.OperationPhaseCompleted)
	}
	if op.CompletedAt == nil {
		t.Fatal("recovered operation must record a completion time")
	}
	if !strings.Contains(op.Message, "recovered from previous failure") ||
		!strings.Contains(op.Message, "config.extra key is reserved") {
		t.Fatalf("message = %q, want recovery note and original cause", op.Message)
	}

	completed := settleOperation(v1alpha1.OperationStatus{Phase: v1alpha1.OperationPhaseCompleted, Message: "done"})
	if completed.Phase != v1alpha1.OperationPhaseCompleted || completed.Message != "done" {
		t.Fatalf("completed operation changed: %+v", completed)
	}
}

func TestEndpointsExcludeTerminatingButKeepStartingPods(t *testing.T) {
	now := metav1.Now()
	pods := []corev1.Pod{
		{DeletionTimestamp: &now, Status: corev1.PodStatus{PodIP: "10.0.0.1"}},
		{},
		{Status: corev1.PodStatus{PodIP: "2001:db8::2"}},
	}
	r := &ClusterReconciler{}
	if got := r.endpoints(pods, 2181); len(got) != 1 || got[0] != "[2001:db8::2]:2181" {
		t.Fatalf("endpoints = %v", got)
	}
	if got := r.endpoints(pods[:2], 2181); len(got) != 0 {
		t.Fatalf("unexpected fallback: %v", got)
	}
}
