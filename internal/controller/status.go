package controller

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

const (
	ConditionStorageReady       = "StorageReady"
	ConditionTopologyReady      = "TopologyReady"
	ConditionAvailable          = "Available"
	ConditionProgressing        = "Progressing"
	ConditionDegraded           = "Degraded"
	ConditionConfigurationReady = "ConfigurationReady"
)

func (r *ClusterReconciler) updateStatus(
	ctx context.Context,
	zk *v1alpha1.ZookeeperCluster,
	obs *observed,
	res *build.Resources,
	op v1alpha1.OperationStatus,
) error {
	status := r.computeStatus(zk, obs, res, op)
	if reflect.DeepEqual(zk.Status, status) {
		return nil
	}
	old := zk.DeepCopy()
	zk.Status = status
	return r.Status().Patch(ctx, zk, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
}

func (r *ClusterReconciler) failWithStatus(
	ctx context.Context,
	zk *v1alpha1.ZookeeperCluster,
	obs *observed,
	res *build.Resources,
	op v1alpha1.OperationStatus,
	err error,
) (ctrl.Result, error) {
	op = failedOperation(op, err)
	if statusErr := r.updateStatus(ctx, zk, obs, res, op); statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	return ctrl.Result{}, err
}

func (r *ClusterReconciler) updateFailureStatus(
	ctx context.Context,
	zk *v1alpha1.ZookeeperCluster,
	op v1alpha1.OperationStatus,
	err error,
) error {
	status := statusAfterObservationFailure(zk, op, err)
	if reflect.DeepEqual(zk.Status, status) {
		return nil
	}
	old := zk.DeepCopy()
	zk.Status = status
	return r.Status().Patch(ctx, zk, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
}

// statusAfterObservationFailure updates failure conditions without replacing
// the last successfully observed membership and runtime fields with zeroes.
func statusAfterObservationFailure(
	zk *v1alpha1.ZookeeperCluster,
	op v1alpha1.OperationStatus,
	err error,
) v1alpha1.ZookeeperClusterStatus {
	status := zk.Status
	status.ObservedGeneration = zk.Generation
	status.Operation = normalizeOperation(op)
	status.Selector = labels.SelectorFromSet(build.SelectorLabels(zk)).String()

	conditions := append([]metav1.Condition(nil), zk.Status.Conditions...)
	message := err.Error()
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionAvailable,
		Status:             metav1.ConditionFalse,
		Reason:             "ObservationFailed",
		Message:            "cannot verify ensemble state: " + message,
		ObservedGeneration: zk.Generation,
	})
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionProgressing,
		Status:             metav1.ConditionTrue,
		Reason:             "ObservationFailed",
		Message:            message,
		ObservedGeneration: zk.Generation,
	})
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionDegraded,
		Status:             metav1.ConditionTrue,
		Reason:             "OperationFailed",
		Message:            message,
		ObservedGeneration: zk.Generation,
	})
	// Workload conditions from an older generation cannot describe the
	// current spec when observation failed; mark them unknown instead of
	// carrying a stale True forward.
	for _, typ := range []string{ConditionConfigurationReady, ConditionTopologyReady} {
		if c := meta.FindStatusCondition(conditions, typ); c != nil && c.ObservedGeneration != zk.Generation {
			meta.SetStatusCondition(&conditions, metav1.Condition{
				Type:               typ,
				Status:             metav1.ConditionUnknown,
				Reason:             "ObservationFailed",
				Message:            "cannot verify " + typ + " while observation fails: " + message,
				ObservedGeneration: zk.Generation,
			})
		}
	}
	markUnobservedStorage(zk, &conditions)
	status.Conditions = conditions
	return status
}

func (r *ClusterReconciler) computeStatus(
	zk *v1alpha1.ZookeeperCluster,
	obs *observed,
	res *build.Resources,
	op v1alpha1.OperationStatus,
) v1alpha1.ZookeeperClusterStatus {
	status := zk.Status
	status.ObservedGeneration = zk.Generation

	status.Members = memberStatuses(zk, obs)
	status.Leader = leaderPod(obs)
	status.ReadyReplicas = int32(readyCount(obs))
	status.Replicas = observedReplicas(obs)
	if obs.config != nil && len(obs.config.Members) > 0 {
		status.Quorum = v1alpha1.Quorum(votingSize(obs.config))
	} else {
		status.Quorum = v1alpha1.Quorum(zk.Spec.Replicas)
	}

	desiredTag := zk.Spec.Image.Tag
	runningTag := majorityTag(obs.pods)
	switch {
	case runningTag == "":
		status.CurrentVersion = desiredTag
		status.TargetVersion = ""
	case runningTag == desiredTag:
		status.CurrentVersion = runningTag
		status.TargetVersion = ""
	default:
		status.CurrentVersion = runningTag
		status.TargetVersion = desiredTag
	}

	status.Endpoints = v1alpha1.Endpoints{
		Client:   fmt.Sprintf("%s:%d", build.ClientHostname(zk, r.ClusterDomain), zk.Spec.ClientPort()),
		External: obs.externalClient,
		Headless: fmt.Sprintf("%s.%s.svc.%s", build.HeadlessServiceName(zk), zk.Namespace, r.ClusterDomain),
	}
	if zk.Spec.Config.AdminServer.IsEnabled() {
		status.Endpoints.Admin = fmt.Sprintf("%s.%s.svc.%s:%d", build.AdminServiceName(zk), zk.Namespace, r.ClusterDomain, zk.Spec.Config.AdminServer.Port)
	}
	if res != nil && res.Discovery != nil {
		status.Discovery = v1alpha1.DiscoveryStatus{
			ConfigMapName: res.Discovery.Name,
			Hash:          res.Discovery.Data["ZOOKEEPER_DISCOVERY_HASH"],
		}
	} else {
		status.Discovery = v1alpha1.DiscoveryStatus{}
	}
	status.Operation = normalizeOperation(op)
	status.Selector = labels.SelectorFromSet(build.SelectorLabels(zk)).String()

	status.Conditions = r.conditions(zk, obs, res, status.Operation)
	if !zk.Spec.Operation.Stopped && obs.sts != nil {
		placement := metav1.Condition{Type: ConditionTopologyReady, ObservedGeneration: zk.Generation, Status: metav1.ConditionTrue, Reason: "DistinctNodes", Message: "members are scheduled on distinct nodes"}
		nodes := map[string]bool{}
		for _, pod := range obs.pods {
			node := pod.Spec.NodeName
			if node != "" {
				nodes[node] = true
			}
		}
		if len(nodes) < len(obs.pods) || int32(len(nodes)) < zk.Spec.Replicas {
			placement.Status = metav1.ConditionFalse
			placement.Reason = "InsufficientDistinctNodes"
			placement.Message = fmt.Sprintf("%d distinct nodes for %d desired members", len(nodes), zk.Spec.Replicas)
		}
		meta.SetStatusCondition(&status.Conditions, placement)
	} else {
		meta.RemoveStatusCondition(&status.Conditions, ConditionTopologyReady)
	}
	return status
}

// Preserve the last observation within a generation, including during checkpoints.
func markUnobservedStorage(zk *v1alpha1.ZookeeperCluster, conditions *[]metav1.Condition) {
	if zk.Spec.Operation.Stopped || len(expectedVolumeNames(zk)) == 0 {
		meta.RemoveStatusCondition(conditions, ConditionStorageReady)
		return
	}
	if c := meta.FindStatusCondition(*conditions, ConditionStorageReady); c != nil && c.ObservedGeneration != zk.Generation {
		meta.SetStatusCondition(conditions, metav1.Condition{
			Type: ConditionStorageReady, Status: metav1.ConditionUnknown, ObservedGeneration: zk.Generation,
			Reason: "PendingObservation", Message: "PVC capacity has not been checked for this generation",
		})
	}
}

func observedReplicas(obs *observed) int32 {
	if obs.sts != nil {
		if obs.sts.Status.Replicas > 0 {
			return obs.sts.Status.Replicas
		}
		if obs.sts.Spec.Replicas != nil {
			return *obs.sts.Spec.Replicas
		}
	}
	return int32(len(obs.pods))
}

func memberStatuses(zk *v1alpha1.ZookeeperCluster, obs *observed) []v1alpha1.MemberStatus {
	members := make([]v1alpha1.MemberStatus, 0)
	podsByID := map[int32]*corev1.Pod{}
	for i := range obs.pods {
		pod := &obs.pods[i]
		podsByID[podID(pod.Name)] = pod
	}

	if obs.config != nil && len(obs.config.Members) > 0 {
		for _, member := range obs.config.Members {
			pod := podsByID[member.ID]
			status := v1alpha1.MemberStatus{
				ID:      member.ID,
				PodName: build.PodName(zk, member.ID-1),
			}
			if pod != nil {
				status.PodName = pod.Name
				status.Ready = isPodReady(pod)
				status.Version = podZookeeperTag(pod)
			}
			if runtime := statusByPod(obs, status.PodName); runtime != nil {
				status.Role = normalizeRole(runtime.Role)
				status.Synced = runtime.Synced
			} else {
				status.Role = v1alpha1.MemberRoleUnknown
			}
			if status.Version == "" {
				status.Version = zk.Spec.Image.Tag
			}
			members = append(members, status)
		}
		return members
	}

	for _, pod := range obs.pods {
		status := v1alpha1.MemberStatus{
			ID:      podID(pod.Name),
			PodName: pod.Name,
			Ready:   isPodReady(&pod),
			Version: podZookeeperTag(&pod),
		}
		if runtime := statusByPod(obs, pod.Name); runtime != nil {
			status.Role = normalizeRole(runtime.Role)
			status.Synced = runtime.Synced
		} else {
			status.Role = v1alpha1.MemberRoleUnknown
		}
		members = append(members, status)
	}
	return members
}

func podZookeeperTag(pod *corev1.Pod) string {
	for _, container := range pod.Spec.Containers {
		if container.Name == build.ZookeeperContainerName {
			return tagOfImage(container.Image)
		}
	}
	return ""
}

func normalizeRole(role string) v1alpha1.MemberRole {
	switch strings.ToLower(role) {
	case "leader":
		return v1alpha1.MemberRoleLeader
	case "follower":
		return v1alpha1.MemberRoleFollower
	case "observer":
		return v1alpha1.MemberRoleObserver
	default:
		return v1alpha1.MemberRoleUnknown
	}
}

func normalizeOperation(op v1alpha1.OperationStatus) v1alpha1.OperationStatus {
	if op.Type == "" {
		op.Type = v1alpha1.OperationTypeNone
	}
	if op.Phase == "" {
		op.Phase = v1alpha1.OperationPhaseNone
	}
	return op
}

func (r *ClusterReconciler) conditions(
	zk *v1alpha1.ZookeeperCluster,
	obs *observed,
	res *build.Resources,
	op v1alpha1.OperationStatus,
) []metav1.Condition {
	conditions := append([]metav1.Condition(nil), zk.Status.Conditions...)
	generation := zk.Generation
	stopped := zk.Spec.Operation.Stopped
	recoveryPending := !stopped && zk.Status.RecoveryReplicas != 0 && !recoverySatisfied(zk, obs)
	availableNow := available(obs, zk) && !stopped && !recoveryPending
	previouslyAvailable := meta.IsStatusConditionTrue(zk.Status.Conditions, ConditionAvailable)
	membershipReady := obs.config != nil && len(obs.config.Members) == int(zk.Spec.Replicas) && r.expectedMembership(zk, obs)
	configReady := (stopped && len(obs.pods) == 0) || (membershipReady && podsAtRevision(zk, obs, res))
	opActive := operationActive(op)

	availableMessage := fmt.Sprintf("%d ready members (%d required), leader %q",
		readyVoting(obs), quorumOf(obs, zk), leaderPod(obs))
	if stopped {
		availableMessage = "cluster is stopped by spec.operation.stopped"
	} else if recoveryPending {
		availableMessage = fmt.Sprintf("waiting for recorded recovery membership: %d/%d voters ready, version %q, leader %q",
			readyVoting(obs), zk.Status.RecoveryReplicas, zk.Status.RecoveryVersion, leaderPod(obs))
	} else if !availableNow {
		availableMessage = fmt.Sprintf("waiting for quorum: %d ready, %d/%d members, leader %q",
			readyVoting(obs), readyCount(obs), len(obs.pods), leaderPod(obs))
	}
	availableReason := reason(availableNow, "QuorumFormed", "QuorumNotFormed")
	if stopped {
		availableReason = "Stopped"
	} else if recoveryPending {
		availableReason = "RecoveryPending"
	}
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionAvailable,
		Status:             boolToCondition(availableNow),
		Reason:             availableReason,
		Message:            availableMessage,
		ObservedGeneration: generation,
	})

	if obs.storage != nil {
		meta.SetStatusCondition(&conditions, *obs.storage)
	} else {
		markUnobservedStorage(zk, &conditions)
	}
	storage := meta.FindStatusCondition(conditions, ConditionStorageReady)
	storagePending := storage != nil && storage.Status != metav1.ConditionTrue
	progressing := zk.Status.ObservedGeneration != generation || opActive || !configReady || storagePending
	progressReason := "Stable"
	progressMessage := "cluster is at the desired revision"
	if opActive {
		progressReason = string(op.Type)
		progressMessage = op.Message
	} else if zk.Status.ObservedGeneration != generation {
		progressReason = "Reconciling"
		progressMessage = "processing a new spec generation"
	} else if storagePending {
		progressReason, progressMessage = storage.Reason, storage.Message
	} else if !configReady {
		progressReason = "RolloutPending"
		progressMessage = "waiting for all pods to use the current configuration"
	}
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionProgressing,
		Status:             boolToCondition(progressing),
		Reason:             progressReason,
		Message:            progressMessage,
		ObservedGeneration: generation,
	})

	previouslyDegraded := meta.FindStatusCondition(zk.Status.Conditions, ConditionDegraded)
	quorumLost := previouslyAvailable || previouslyDegraded != nil && previouslyDegraded.Reason == "QuorumLost"
	degraded := op.Phase == v1alpha1.OperationPhaseFailed || (!stopped && quorumLost && !availableNow)
	degradedReason := "Healthy"
	degradedMessage := "quorum is available"
	if stopped {
		degradedMessage = "cluster is stopped"
	}
	if op.Phase == v1alpha1.OperationPhaseFailed {
		degradedReason = "OperationFailed"
		degradedMessage = op.Message
	} else if degraded {
		degradedReason = "QuorumLost"
		degradedMessage = availableMessage
	}
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionDegraded,
		Status:             boolToCondition(degraded),
		Reason:             degradedReason,
		Message:            degradedMessage,
		ObservedGeneration: generation,
	})

	configReason := "PodsAtRevision"
	configMessage := "all pods use the current configuration"
	if !stopped && obs.config == nil {
		configReason, configMessage = "MembershipUnknown", "waiting for a trustworthy ensemble configuration"
	} else if !stopped && !membershipReady {
		configReason, configMessage = "MembershipMismatch", "committed membership does not match the desired participants and addresses"
	} else if !configReady {
		configReason = "RolloutPending"
		configMessage = "waiting for pods to use the current configuration"
	}
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionConfigurationReady,
		Status:             boolToCondition(configReady),
		Reason:             configReason,
		Message:            configMessage,
		ObservedGeneration: generation,
	})

	return conditions
}

func podsAtRevision(zk *v1alpha1.ZookeeperCluster, obs *observed, res *build.Resources) bool {
	if res == nil || len(obs.pods) != int(zk.Spec.Replicas) || readyVoting(obs) != int(zk.Spec.Replicas) {
		return false
	}
	for i := range obs.pods {
		if obs.pods[i].Annotations[build.ConfigHashAnnotation] != res.ConfigHash ||
			res.StatefulSet != nil && obs.pods[i].Annotations[build.RevisionAnnotation] != res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation] {
			return false
		}
	}
	return true
}

func operationActive(op v1alpha1.OperationStatus) bool {
	switch op.Phase {
	case "", v1alpha1.OperationPhaseNone, v1alpha1.OperationPhaseCompleted, v1alpha1.OperationPhaseFailed:
		return false
	default:
		return true
	}
}

func readyVoting(obs *observed) int {
	if obs.config == nil {
		return 0
	}
	count := 0
	leader := leaderPod(obs)
	for i := range obs.pods {
		pod := &obs.pods[i]
		if votingMember(obs.config, podID(pod.Name)) && servingVoter(obs, pod) && synchronizedWith(obs, pod, leader) {
			count++
		}
	}
	return count
}

func quorumOf(obs *observed, zk *v1alpha1.ZookeeperCluster) int32 {
	if obs.config != nil && len(obs.config.Members) > 0 {
		return v1alpha1.Quorum(votingSize(obs.config))
	}
	return v1alpha1.Quorum(zk.Spec.Replicas)
}

func boolToCondition(v bool) metav1.ConditionStatus {
	if v {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

func reason(v bool, whenTrue, whenFalse string) string {
	if v {
		return whenTrue
	}
	return whenFalse
}
