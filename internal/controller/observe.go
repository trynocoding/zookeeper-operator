package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

type observed struct {
	sts         *appsv1.StatefulSet
	pods        []corev1.Pod
	client      ensemble.Client
	config      *ensemble.Config
	members     []ensemble.MemberStatus
	ensembleErr error
}

func sortPods(pods []corev1.Pod) {
	sort.Slice(pods, func(i, j int) bool {
		return podOrdinal(pods[i].Name) < podOrdinal(pods[j].Name)
	})
}

func podOrdinal(name string) int32 {
	idx := strings.LastIndex(name, "-")
	if idx < 0 {
		return 1 << 30
	}
	v, err := strconv.ParseInt(name[idx+1:], 10, 32)
	if err != nil {
		return 1 << 30
	}
	return int32(v)
}

func podID(podName string) int32 {
	return podOrdinal(podName) + 1
}

func isPodReady(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func readyCount(obs *observed) int {
	count := 0
	for i := range obs.pods {
		if isPodReady(&obs.pods[i]) {
			count++
		}
	}
	return count
}

func podRefs(pods []corev1.Pod) []ensemble.PodRef {
	refs := make([]ensemble.PodRef, 0, len(pods))
	for i := range pods {
		pod := &pods[i]
		refs = append(refs, ensemble.PodRef{
			ID:      podID(pod.Name),
			Name:    pod.Name,
			IP:      pod.Status.PodIP,
			Ordinal: podOrdinal(pod.Name),
		})
	}
	return refs
}

func statusByPod(obs *observed, podName string) *ensemble.MemberStatus {
	for i := range obs.members {
		if obs.members[i].PodName == podName {
			return &obs.members[i]
		}
	}
	return nil
}

func roleOf(obs *observed, podName string) string {
	if status := statusByPod(obs, podName); status != nil && status.Role != "" {
		return status.Role
	}
	return "unknown"
}

func leaderPod(obs *observed) string {
	for i := range obs.members {
		if obs.members[i].Role == "leader" {
			return obs.members[i].PodName
		}
	}
	return ""
}

func available(obs *observed, zk *v1alpha1.ZookeeperCluster) bool {
	if obs.config == nil || len(obs.config.Members) == 0 {
		return false
	}
	return leaderPod(obs) != "" && readyCount(obs) >= int(v1alpha1.Quorum(int32(len(obs.config.Members))))
}

func needsRollout(obs *observed, desired *appsv1.StatefulSet) bool {
	if desired == nil {
		return false
	}
	desiredRevision := desired.Spec.Template.Annotations[build.RevisionAnnotation]
	desiredConfig := desired.Spec.Template.Annotations[build.ConfigHashAnnotation]
	for i := range obs.pods {
		if obs.pods[i].Annotations[build.RevisionAnnotation] != desiredRevision ||
			obs.pods[i].Annotations[build.ConfigHashAnnotation] != desiredConfig {
			return true
		}
	}
	return false
}

func rolloutProgress(obs *observed, desired *appsv1.StatefulSet) (total, updated int) {
	if desired == nil || desired.Spec.Replicas == nil {
		return 0, 0
	}
	total = int(*desired.Spec.Replicas)
	desiredRevision := desired.Spec.Template.Annotations[build.RevisionAnnotation]
	for i := range obs.pods {
		if obs.pods[i].Annotations[build.RevisionAnnotation] == desiredRevision {
			updated++
		}
	}
	return total, updated
}

// chooseRolloutVictim picks one pod to restart. It refuses to act unless the ensemble is
// healthy and removing one member leaves a quorum. Followers go before the leader.
func (r *ClusterReconciler) chooseRolloutVictim(obs *observed, desired *appsv1.StatefulSet) (*corev1.Pod, error) {
	if desired == nil {
		return nil, nil
	}
	if obs.config == nil {
		return nil, fmt.Errorf("waiting for a trustworthy ensemble configuration")
	}
	quorum := int(v1alpha1.Quorum(int32(len(obs.config.Members))))
	ready := readyCount(obs)
	if len(obs.config.Members) > 2 && ready-1 < quorum {
		return nil, fmt.Errorf("waiting for quorum headroom: %d ready, %d required", ready, quorum+1)
	}
	if leaderPod(obs) == "" {
		return nil, fmt.Errorf("waiting for a leader before restarting members")
	}
	for i := range obs.pods {
		if !isPodReady(&obs.pods[i]) {
			return nil, fmt.Errorf("waiting for pod %s to become ready", obs.pods[i].Name)
		}
	}

	desiredRevision := desired.Spec.Template.Annotations[build.RevisionAnnotation]
	var followers, leaders, others []*corev1.Pod
	for i := range obs.pods {
		pod := &obs.pods[i]
		if pod.Annotations[build.RevisionAnnotation] == desiredRevision {
			continue
		}
		switch roleOf(obs, pod.Name) {
		case "follower", "observer":
			followers = append(followers, pod)
		case "leader":
			leaders = append(leaders, pod)
		default:
			others = append(others, pod)
		}
	}
	if len(followers) > 0 {
		return followers[0], nil
	}
	if len(others) > 0 {
		return others[0], nil
	}
	if len(leaders) > 0 {
		return leaders[0], nil
	}
	return nil, nil
}

func planHash(res *build.Resources) string {
	if res == nil || res.StatefulSet == nil {
		return ""
	}
	revision := res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation]
	sum := sha256.Sum256([]byte(revision + "\x00" + res.ConfigHash))
	return hex.EncodeToString(sum[:])[:16]
}

func tagOfImage(image string) string {
	if idx := strings.LastIndex(image, ":"); idx >= 0 && idx > strings.LastIndex(image, "/") {
		return image[idx+1:]
	}
	return image
}

func majorityTag(pods []corev1.Pod) string {
	counts := map[string]int{}
	for i := range pods {
		for _, container := range pods[i].Spec.Containers {
			if container.Name == build.ZookeeperContainerName {
				tag := tagOfImage(container.Image)
				counts[tag]++
			}
		}
	}
	best := ""
	bestCount := 0
	for tag, count := range counts {
		if count > bestCount {
			best, bestCount = tag, count
		}
	}
	return best
}

func conditionTrue(conditions []metav1.Condition, conditionType string) bool {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return conditions[i].Status == metav1.ConditionTrue
		}
	}
	return false
}

func (r *ClusterReconciler) fail(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, err error) (ctrl.Result, error) {
	return r.failWithStatus(ctx, zk, obs, nil, currentOperation(zk), err)
}

func failedOperation(op v1alpha1.OperationStatus, err error) v1alpha1.OperationStatus {
	now := metav1.Now()
	op.Phase = v1alpha1.OperationPhaseFailed
	op.CompletedAt = &now
	op.Message = err.Error()
	return op
}
