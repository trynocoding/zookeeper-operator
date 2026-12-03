package controller

import (
	"fmt"
	"strconv"
	"strings"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func (r *ClusterReconciler) plan(zk *v1alpha1.ZookeeperCluster, obs *observed) plannedAction {
	current := statefulReplicas(obs.sts)
	spec := zk.Spec.Replicas
	wait := func(message string) plannedAction {
		return plannedAction{kind: actionWait, stsReplicas: current, message: message}
	}
	resize := func(replicas int32) plannedAction {
		return plannedAction{kind: actionResize, stsReplicas: replicas}
	}

	switch {
	case obs.sts == nil && zk.Spec.Operation.Stopped:
		return plannedAction{kind: actionNone}
	case obs.sts == nil && zk.Status.RecoveryReplicas != 0:
		return resize(zk.Status.RecoveryReplicas)
	case obs.sts == nil:
		return plannedAction{kind: actionBootstrap, stsReplicas: spec}
	case current == 0 && zk.Spec.Operation.Stopped:
		return plannedAction{kind: actionNone}
	case current == 0 && zk.Status.RecoveryReplicas != 0:
		return resize(zk.Status.RecoveryReplicas)
	case current == 0:
		return wait("stopped cluster has no recorded recovery membership")
	case obs.config == nil:
		return wait("waiting for a trustworthy ensemble configuration")
	}

	count := int32(len(obs.config.Members))
	if !r.expectedMembership(zk, obs) {
		return wait("committed ZooKeeper membership does not match StatefulSet identities")
	}
	version := strconv.FormatInt(obs.config.Version, 16)
	allServing := readyVoting(obs) == int(count) && leaderPod(obs) != ""

	if zk.Status.RecoveryReplicas != 0 && !zk.Spec.Operation.Stopped {
		if !recoverySatisfied(zk, obs) {
			return wait("waiting for the recorded recovery membership to form")
		}
		return plannedAction{kind: actionClearRecovery, stsReplicas: current}
	}

	if id := zk.Status.PendingJoin; id != 0 {
		if id > count && id > zk.Spec.Replicas {
			// The join was recorded for a target that no longer needs it.
			return plannedAction{kind: actionClearJoin, stsReplicas: current}
		}
		switch {
		case id == count && current == count && allServing:
			return plannedAction{kind: actionClearJoin, stsReplicas: current}
		case id == count+1 && current == count && allServing:
			return resize(id)
		case id == count+1 && current == id && allServing:
			for i := range obs.pods {
				pod := &obs.pods[i]
				if podID(pod.Name) == id && synchronizedWith(obs, pod, leaderPod(obs)) {
					return plannedAction{kind: actionAddMember, member: member(id, zk, r.ClusterDomain), stsReplicas: current}
				}
			}
		}
		return wait(fmt.Sprintf("waiting for joining member %d to synchronize", id))
	}

	switch {
	case count == current+1 && allServingExceptNext(obs, count):
		// Recover a reconfiguration-first scale-up interrupted on an older operator.
		return resize(count)
	case count == current-1 && allServing:
		return plannedAction{kind: actionShrink, stsReplicas: count}
	case count != current:
		return wait("waiting for the current membership transition to complete")
	case hasExcessPods(obs, current):
		return wait("waiting for the removed Pod to exit")
	case zk.Spec.Operation.Stopped && zk.Status.RecoveryReplicas == current && strings.EqualFold(zk.Status.RecoveryVersion, version):
		return resize(0)
	case zk.Spec.Operation.Stopped && !available(obs, zk):
		return wait("waiting for a leader and voting quorum before recording recovery membership")
	case zk.Spec.Operation.Stopped:
		return plannedAction{kind: actionSaveRecovery, stsReplicas: current}
	case !allServing:
		return wait("waiting for all committed voters to synchronize")
	case current < spec:
		return plannedAction{kind: actionSaveJoin, stsReplicas: current}
	case current > spec:
		return plannedAction{kind: actionRemoveMember, removeID: current, stsReplicas: current}
	default:
		return plannedAction{kind: actionNone, stsReplicas: current}
	}
}

// shouldPrioritizeMembership allows a pending scale-up to proceed while an
// upgrade is active when the rollout cannot make progress because there is no
// quorum headroom. Scaling up adds voters, so it is safe to do first.
func (r *ClusterReconciler) shouldPrioritizeMembership(zk *v1alpha1.ZookeeperCluster, obs *observed, plan plannedAction) bool {
	if zk.Status.Operation.Phase == v1alpha1.OperationPhaseWaitingForApproval || obs.config == nil {
		return false
	}
	current := statefulReplicas(obs.sts)
	switch plan.kind {
	case actionSaveJoin:
	case actionResize:
		if plan.stsReplicas <= current {
			return false
		}
	default:
		return false
	}
	quorum := int(v1alpha1.Quorum(votingSize(obs.config)))
	return readyVoting(obs)-1 < quorum
}

// canForceRollout reports whether a waiting plan should be turned into a
// targeted restart of a stale pod after the known-good template is published.
func (r *ClusterReconciler) canForceRollout(zk *v1alpha1.ZookeeperCluster, obs *observed, plan plannedAction, desiredRevision string) bool {
	if zk.Spec.Operation.Stopped || plan.kind != actionWait || obs.config == nil || obs.sts == nil || zk.Status.RecoveryReplicas != 0 {
		return false
	}
	if !r.expectedMembership(zk, obs) || hasExcessPods(obs, statefulReplicas(obs.sts)) {
		return false
	}
	return safeStalePod(obs, desiredRevision, zk.Status.PendingJoin, allowDowntimeRestart(zk), statefulReplicas(obs.sts)) != nil
}

func (r *ClusterReconciler) expectedMembership(zk *v1alpha1.ZookeeperCluster, obs *observed) bool {
	for i, actual := range obs.config.Members {
		want := member(int32(i)+1, zk, r.ClusterDomain)
		if actual.ID != want.ID || !strings.EqualFold(strings.TrimSuffix(actual.Host, "."), want.Host) ||
			actual.Role != "participant" || actual.QuorumPort != want.QuorumPort || actual.ElectionPort != want.ElectionPort ||
			actual.ClientPort != want.ClientPort {
			return false
		}
	}
	return true
}

func hasExcessPods(obs *observed, replicas int32) bool {
	for i := range obs.pods {
		if podID(obs.pods[i].Name) > replicas {
			return true
		}
	}
	return false
}

func allServingExceptNext(obs *observed, count int32) bool {
	return leaderPod(obs) != "" && readyVoting(obs) == int(count-1)
}

func (r *ClusterReconciler) joinSeed(zk *v1alpha1.ZookeeperCluster, obs *observed) string {
	id := zk.Status.PendingJoin
	if id == 0 || obs.config == nil || votingMember(obs.config, id) {
		return ""
	}
	members := build.SeedFromConfig(obs.config)
	members = append(members, member(id, zk, r.ClusterDomain))
	return build.RenderDynamicSeed(members)
}

func isMembershipAction(kind actionKind) bool {
	switch kind {
	case actionSaveJoin, actionResize, actionShrink, actionAddMember, actionRemoveMember:
		return true
	default:
		return false
	}
}

func upgradeOperationActive(op v1alpha1.OperationStatus) bool {
	return operationActive(op) && op.Type == v1alpha1.OperationTypeUpgrade
}

func membershipOperationActive(op v1alpha1.OperationStatus) bool {
	if !operationActive(op) {
		return false
	}
	return op.Type == v1alpha1.OperationTypeScaleUp || op.Type == v1alpha1.OperationTypeScaleDown
}

// recoverySatisfied reports whether the live ensemble matches the membership
// and configuration version recorded before the cluster was stopped.
func recoverySatisfied(zk *v1alpha1.ZookeeperCluster, obs *observed) bool {
	if zk.Status.RecoveryReplicas == 0 || obs.config == nil {
		return false
	}
	count := int32(len(obs.config.Members))
	version := strconv.FormatInt(obs.config.Version, 16)
	return count == zk.Status.RecoveryReplicas &&
		strings.EqualFold(version, zk.Status.RecoveryVersion) &&
		readyVoting(obs) == int(count) &&
		leaderPod(obs) != ""
}
