package controller

import (
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func readyPod(name string, configHash string) corev1.Pod {
	return corev1.Pod{
		Name:        name,
		Namespace:   "default",
		Annotations: map[string]string{build.ConfigHashAnnotation: configHash},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: build.ZookeeperContainerName, Image: "zookeeper:3.9.7"},
		}},
	}
}

func healthyObserved() *observed {
	zk := testZk(3)
	cfg := &ensemble.Config{Version: 1, Members: []ensemble.Member{
		member(1, zk, "cluster.local"), member(2, zk, "cluster.local"), member(3, zk, "cluster.local"),
	}}
	return &observed{
		sts:    &appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{Replicas: 3}, Spec: appsv1.StatefulSetSpec{Replicas: new(int32(3))}},
		config: cfg,
		pods:   []corev1.Pod{readyPod("zk-0", "h"), readyPod("zk-1", "h"), readyPod("zk-2", "h")},
		members: []ensemble.MemberStatus{
			{ID: 1, PodName: "zk-0", Role: "follower", Reachable: true, Synced: true},
			{ID: 2, PodName: "zk-1", Role: "leader", Reachable: true, Synced: true},
			{ID: 3, PodName: "zk-2", Role: "follower", Reachable: true, Synced: true},
		},
	}
}

func TestFailureStatusPreservesObservedFields(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	zk.Generation = 6
	res := &build.Resources{ConfigHash: "h"}
	zk.Status = r.computeStatus(zk, healthyObserved(), res, v1alpha1.OperationStatus{})
	err := errors.New("secret zk-superuser is missing; restore the original credential from backup")
	op := failedOperation(currentOperation(zk), err)
	status := statusAfterObservationFailure(zk, op, err)

	if len(status.Members) != 3 || status.Leader != "zk-1" || status.ReadyReplicas != 3 ||
		status.Replicas != 3 || status.Quorum != 2 {
		t.Fatalf("observed fields were cleared: members=%d leader=%q ready=%d replicas=%d quorum=%d",
			len(status.Members), status.Leader, status.ReadyReplicas, status.Replicas, status.Quorum)
	}
	if status.ObservedGeneration != zk.Generation {
		t.Fatalf("observedGeneration = %d, want %d", status.ObservedGeneration, zk.Generation)
	}
	if status.Operation.Phase != v1alpha1.OperationPhaseFailed || status.Operation.Message != err.Error() {
		t.Fatalf("operation = %+v", status.Operation)
	}
	if !meta.IsStatusConditionFalse(status.Conditions, ConditionAvailable) {
		t.Fatal("Available must be false when observation failed")
	}
	if c := meta.FindStatusCondition(status.Conditions, ConditionAvailable); c == nil || c.Reason != "ObservationFailed" {
		t.Fatalf("Available condition = %+v", c)
	}
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionProgressing) ||
		!meta.IsStatusConditionTrue(status.Conditions, ConditionDegraded) {
		t.Fatal("failure must be progressing and degraded")
	}
	if c := meta.FindStatusCondition(status.Conditions, ConditionDegraded); c == nil || c.Reason != "OperationFailed" {
		t.Fatalf("Degraded condition = %+v", c)
	}
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionConfigurationReady) {
		t.Fatal("ConfigurationReady from the last observation should not be cleared by a pre-observation failure in the same generation")
	}

	// A generation change makes the carried-over workload conditions stale.
	zk.Generation++
	zk.Status = status
	stale := statusAfterObservationFailure(zk, op, err)
	if stale.ObservedGeneration != zk.Generation {
		t.Fatalf("observedGeneration = %d, want %d", stale.ObservedGeneration, zk.Generation)
	}
	for _, typ := range []string{ConditionConfigurationReady, ConditionTopologyReady} {
		c := meta.FindStatusCondition(stale.Conditions, typ)
		if c == nil || c.Status != metav1.ConditionUnknown || c.Reason != "ObservationFailed" ||
			c.ObservedGeneration != zk.Generation {
			t.Fatalf("%s condition = %+v, want Unknown for the failed generation", typ, c)
		}
	}

	empty := statusAfterObservationFailure(testZk(3), v1alpha1.OperationStatus{}, err)
	if empty.Quorum != 0 {
		t.Fatalf("quorum = %d, want 0 without an observed committed configuration", empty.Quorum)
	}
}
func TestComputeStatusAvailable(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	res := &build.Resources{ConfigHash: "h"}
	status := r.computeStatus(zk, healthyObserved(), res, v1alpha1.OperationStatus{})

	if !meta.IsStatusConditionTrue(status.Conditions, ConditionAvailable) {
		t.Fatalf("Available should be true: %+v", status.Conditions)
	}
	if status.Leader != "zk-1" {
		t.Fatalf("leader = %q, want zk-1", status.Leader)
	}
	if status.Quorum != 2 || status.ReadyReplicas != 3 {
		t.Fatalf("quorum/ready = %d/%d, want 2/3", status.Quorum, status.ReadyReplicas)
	}
	if len(status.Members) != 3 || status.Members[1].Role != v1alpha1.MemberRoleLeader {
		t.Fatalf("unexpected members: %+v", status.Members)
	}
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionConfigurationReady) {
		t.Fatalf("ConfigurationReady should be true")
	}
}

func TestComputeStatusDegradedAfterQuorumLoss(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	zk.Status.Conditions = []metav1.Condition{{
		Type: ConditionAvailable, Status: metav1.ConditionTrue, Reason: "QuorumFormed",
	}}
	obs := healthyObserved()
	obs.members = nil // no leader visible
	status := r.computeStatus(zk, obs, nil, v1alpha1.OperationStatus{})
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionDegraded) {
		t.Fatalf("Degraded should be true after losing quorum: %+v", status.Conditions)
	}
	if meta.IsStatusConditionTrue(status.Conditions, ConditionAvailable) {
		t.Fatalf("Available should be false")
	}
	zk.Status = status
	status = r.computeStatus(zk, obs, nil, v1alpha1.OperationStatus{})
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionDegraded) {
		t.Fatalf("Degraded should remain true until quorum is restored")
	}
}

func TestComputeStatusConfigurationNotReady(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	res := &build.Resources{ConfigHash: "different"}
	status := r.computeStatus(zk, healthyObserved(), res, v1alpha1.OperationStatus{})
	if meta.IsStatusConditionTrue(status.Conditions, ConditionConfigurationReady) {
		t.Fatalf("ConfigurationReady should be false when pods use a different hash")
	}
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionProgressing) {
		t.Fatalf("Progressing should be true while configuration is rolling")
	}
}

func TestComputeStatusRecoveryPending(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	zk.Status.RecoveryReplicas = 3
	zk.Status.RecoveryVersion = "2"
	op := v1alpha1.OperationStatus{Type: v1alpha1.OperationTypeNone, Phase: v1alpha1.OperationPhasePlanning}
	status := r.computeStatus(zk, healthyObserved(), &build.Resources{ConfigHash: "h"}, op)
	if meta.IsStatusConditionTrue(status.Conditions, ConditionAvailable) {
		t.Fatal("Available must be false while the recovery version differs")
	}
	condition := meta.FindStatusCondition(status.Conditions, ConditionAvailable)
	if condition == nil || condition.Reason != "RecoveryPending" {
		t.Fatalf("Available reason = %+v, want RecoveryPending", condition)
	}
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionProgressing) {
		t.Fatal("Progressing should be true during recovery")
	}

	zk.Status.RecoveryVersion = "1"
	if !recoverySatisfied(zk, healthyObserved()) {
		t.Fatal("matching count/version/serving members should satisfy recovery")
	}
	status = r.computeStatus(zk, healthyObserved(), &build.Resources{ConfigHash: "h"}, op)
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionAvailable) {
		t.Fatal("Available should recover once the recorded membership is satisfied")
	}
}

func TestComputeStatusStoppedBeatsRecoveryPending(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	zk.Spec.Operation.Stopped = true
	zk.Status.RecoveryReplicas = 3
	zk.Status.RecoveryVersion = "2"
	status := r.computeStatus(zk, healthyObserved(), nil, v1alpha1.OperationStatus{})
	condition := meta.FindStatusCondition(status.Conditions, ConditionAvailable)
	if condition == nil || condition.Reason != "Stopped" {
		t.Fatalf("Available reason = %+v, want Stopped", condition)
	}
}

func TestRecoverySatisfiedCaseInsensitiveVersion(t *testing.T) {
	zk := testZk(3)
	zk.Status.RecoveryReplicas = 3
	zk.Status.RecoveryVersion = "2A"
	obs := healthyObserved()
	obs.config.Version = 42
	if !recoverySatisfied(zk, obs) {
		t.Fatal("hex recovery version comparison must be case-insensitive")
	}
}

func TestComputeStatusOperation(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	obs := healthyObserved()
	op := v1alpha1.OperationStatus{
		Type: v1alpha1.OperationTypeUpgrade, Phase: v1alpha1.OperationPhaseRolling, Message: "rolling",
	}
	status := r.computeStatus(zk, obs, nil, op)
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionProgressing) {
		t.Fatalf("Progressing should be true during an operation")
	}
	if status.Operation.Type != v1alpha1.OperationTypeUpgrade || status.Operation.Phase != v1alpha1.OperationPhaseRolling {
		t.Fatalf("operation not preserved: %+v", status.Operation)
	}
}

func TestAvailableWithUnexpectedMembership(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	obs := healthyObserved()
	obs.config.Members[1].Host = "other.example"
	status := r.computeStatus(testZk(3), obs, &build.Resources{ConfigHash: "h"}, v1alpha1.OperationStatus{})
	c := meta.FindStatusCondition(status.Conditions, ConditionConfigurationReady)
	if !meta.IsStatusConditionTrue(status.Conditions, ConditionAvailable) || c == nil || c.Status != "False" || c.Reason != "MembershipMismatch" {
		t.Fatal(status.Conditions)
	}
}
