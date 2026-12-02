package controller

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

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
