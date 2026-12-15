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
	storage         *metav1.Condition
	sts             *appsv1.StatefulSet
	pods            []corev1.Pod
	client          ensemble.Client
	config          *ensemble.Config
	members         []ensemble.MemberStatus
	ensembleErr     error
	unownedPods     int32
	clientTLSCAHash string
	externalClient  string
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
			ID:        podID(pod.Name),
			Name:      pod.Name,
			IP:        pod.Status.PodIP,
			Ordinal:   podOrdinal(pod.Name),
			AdminPort: podAdminPort(pod),
		})
	}
	return refs
}

func podAdminPort(pod *corev1.Pod) *int32 {
	for _, container := range pod.Spec.Containers {
		if container.Name != build.ZookeeperContainerName || container.ReadinessProbe == nil || container.ReadinessProbe.Exec == nil {
			continue
		}
		if !strings.Contains(strings.Join(container.ReadinessProbe.Exec.Command, " "), "/commands/srvr") {
			port := int32(0)
			return &port
		}
		for _, port := range container.Ports {
			if port.Name == "admin" {
				adminPort := port.ContainerPort
				return &adminPort
			}
		}
	}
	return nil
}

func votingMember(cfg *ensemble.Config, id int32) bool {
	if cfg == nil {
		return false
	}
	for _, member := range cfg.Members {
		if member.ID == id && (member.Role == "participant" || member.Role == "") {
			return true
		}
	}
	return false
}

func votingSize(cfg *ensemble.Config) int32 {
	var count int32
	if cfg != nil {
		for _, member := range cfg.Members {
			if member.Role == "participant" || member.Role == "" {
				count++
			}
		}
	}
	return count
}

func servingMember(obs *observed, pod *corev1.Pod) bool {
	status := statusByPod(obs, pod.Name)
	return isPodReady(pod) && status != nil && status.ID == podID(pod.Name) &&
		status.Reachable && status.Synced && (status.Role == "leader" || status.Role == "follower")
}

func servingVoter(obs *observed, pod *corev1.Pod) bool {
	if !servingMember(obs, pod) {
		return false
	}
	status := statusByPod(obs, pod.Name)
	return status.Voting == nil || *status.Voting
}

func synchronizedWith(obs *observed, pod *corev1.Pod, leader string) bool {
	if !servingMember(obs, pod) {
		return false
	}
	status := statusByPod(obs, pod.Name)
	leaderStatus := statusByPod(obs, leader)
	return leaderStatus != nil && status.Epoch == leaderStatus.Epoch && (status.LeaderID == 0 || status.LeaderID == leaderStatus.ID)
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
	leader := ""
	for i := range obs.pods {
		pod := &obs.pods[i]
		if votingMember(obs.config, podID(pod.Name)) && servingVoter(obs, pod) && roleOf(obs, pod.Name) == "leader" {
			if leader != "" {
				return ""
			}
			leader = pod.Name
		}
	}
	return leader
}

func disruptionFloor(zk *v1alpha1.ZookeeperCluster, obs *observed, desired int32) int32 {
	if obs.sts == nil {
		return v1alpha1.Quorum(zk.Spec.Replicas)
	}
	current := statefulReplicas(obs.sts)
	if obs.config == nil || current != desired || votingSize(obs.config) != current || hasExcessPods(obs, current) {
		// Until convergence, do not let voluntary disruptions consume votes
		// required for the pending membership or workload transition.
		return max(current, int32(len(obs.pods)), v1alpha1.Quorum(votingSize(obs.config))) + obs.unownedPods
	}
	quorum := v1alpha1.Quorum(votingSize(obs.config))
	headroom := int32(readyVoting(obs)) - quorum
	if headroom < 0 {
		// IfHealthyBudget admits running NotReady pods when currentHealthy
		// reaches minAvailable, even with zero disruptionsAllowed. A NotReady
		// voter may still be participating. Until we've verified quorum, keep
		// the floor out of reach even if every expected pod becomes Ready.
		return max(current, int32(len(obs.pods))) + obs.unownedPods + 1
	}
	// PDB counts Ready pods, not voters. Cap the budget at the number of
	// surplus synchronized voters, even if every eviction hits a voter.
	ready := int32(readyCount(obs)) + obs.unownedPods
	return ready - headroom
}

func available(obs *observed, zk *v1alpha1.ZookeeperCluster) bool {
	if obs.config == nil || len(obs.config.Members) == 0 {
		return false
	}
	return leaderPod(obs) != "" && readyVoting(obs) >= int(v1alpha1.Quorum(votingSize(obs.config)))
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

// allowDowntimeRestart reports whether the user explicitly accepted a
// temporary loss of quorum for a targeted pod restart.
func allowDowntimeRestart(zk *v1alpha1.ZookeeperCluster) bool {
	if zk == nil {
		return false
	}
	value, ok := zk.Annotations[build.AllowDowntimeRestartAnnotation]
	if !ok {
		return false
	}
	enabled, err := strconv.ParseBool(strings.TrimSpace(value))
	return err == nil && enabled
}

func memberInConfig(cfg *ensemble.Config, id int32) bool {
	if cfg == nil {
		return false
	}
	for _, member := range cfg.Members {
		if member.ID == id {
			return true
		}
	}
	return false
}

// podFailedLocally reports positive evidence that the ZooKeeper process is not
// running. It deliberately does not treat "not Ready" alone as failure: a pod
// whose readiness probe fails may still be a live voter.
func podFailedLocally(pod *corev1.Pod) bool {
	switch pod.Status.Phase {
	case corev1.PodPending, corev1.PodFailed, corev1.PodSucceeded:
		return true
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != build.ZookeeperContainerName {
			continue
		}
		return status.State.Terminated != nil || status.State.Waiting != nil
	}
	return false
}

func stalePodRestartable(obs *observed, pod *corev1.Pod, desiredRevision string, pendingJoin int32, allowDowntime bool) bool {
	if pod.DeletionTimestamp != nil {
		return false
	}
	if pod.Annotations[build.RevisionAnnotation] == desiredRevision {
		return false
	}
	id := podID(pod.Name)
	if id == pendingJoin && !memberInConfig(obs.config, id) {
		return true
	}
	if votingMember(obs.config, id) && podFailedLocally(pod) {
		return true
	}
	return allowDowntime && !servingMember(obs, pod)
}

// safeStalePod only selects a stale pod if the replacement template is
// already serving on a committed voter. A published template alone may be bad.
// Config voters are preferred over a pending joining pod. Pods at or above
// limit are being removed by a scale-down and are not rollout victims.
func safeStalePod(obs *observed, desiredRevision string, pendingJoin int32, allowDowntime bool, limit int32) *corev1.Pod {
	if !revisionHasServingVoter(obs, desiredRevision) {
		return nil
	}
	var fallback *corev1.Pod
	for i := range obs.pods {
		pod := &obs.pods[i]
		if limit >= 0 && podOrdinal(pod.Name) >= limit {
			continue
		}
		if !stalePodRestartable(obs, pod, desiredRevision, pendingJoin, allowDowntime) {
			continue
		}
		if votingMember(obs.config, podID(pod.Name)) {
			return pod
		}
		if fallback == nil {
			fallback = pod
		}
	}
	return fallback
}

// revisionHasServingVoter verifies a revision against a committed participant,
// not against a joining pod that happens to be synchronized.
func revisionHasServingVoter(obs *observed, desiredRevision string) bool {
	if desiredRevision == "" || obs.config == nil {
		return false
	}
	for i := range obs.pods {
		pod := &obs.pods[i]
		if pod.Annotations[build.RevisionAnnotation] == desiredRevision && votingMember(obs.config, podID(pod.Name)) && servingVoter(obs, pod) {
			return true
		}
	}
	return false
}

// chooseRolloutVictim picks one pod to restart. A pod that is provably not
// voting can be restarted without eviction headroom; serving voters require
// either headroom or the explicit allow-downtime-restart annotation.
func (r *ClusterReconciler) chooseRolloutVictim(zk *v1alpha1.ZookeeperCluster, obs *observed, desired *appsv1.StatefulSet) (*corev1.Pod, bool, error) {
	if desired == nil {
		return nil, false, nil
	}
	if obs.config == nil {
		return nil, false, fmt.Errorf("waiting for a trustworthy ensemble configuration")
	}
	desiredRevision := ""
	if desired.Spec.Template.Annotations != nil {
		desiredRevision = desired.Spec.Template.Annotations[build.RevisionAnnotation]
	}
	allowDowntime := allowDowntimeRestart(zk)
	pendingJoin := int32(0)
	if zk != nil {
		pendingJoin = zk.Status.PendingJoin
	}
	quorum := int(v1alpha1.Quorum(votingSize(obs.config)))
	ready := readyVoting(obs)
	limit := int32(-1)
	if desired.Spec.Replicas != nil {
		limit = *desired.Spec.Replicas
	}

	if victim := safeStalePod(obs, desiredRevision, pendingJoin, allowDowntime, limit); victim != nil {
		if ready < quorum && !allowDowntime {
			return nil, false, fmt.Errorf("waiting for quorum or %s=%q before restarting %s", build.AllowDowntimeRestartAnnotation, "true", victim.Name)
		}
		return victim, true, nil
	}

	if ready-1 < quorum {
		if !allowDowntime {
			return nil, false, fmt.Errorf("waiting for quorum headroom: %d ready, %d required", ready, quorum+1)
		}
	} else {
		if leaderPod(obs) == "" {
			return nil, false, fmt.Errorf("waiting for a leader before restarting members")
		}
		for i := range obs.pods {
			if votingMember(obs.config, podID(obs.pods[i].Name)) && !servingVoter(obs, &obs.pods[i]) {
				return nil, false, fmt.Errorf("waiting for voting pod %s to sync", obs.pods[i].Name)
			}
		}
	}

	bypassPDB := ready-1 < quorum // only reachable with the downtime annotation
	var followers, leaders []*corev1.Pod
	for i := range obs.pods {
		pod := &obs.pods[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if limit >= 0 && podOrdinal(pod.Name) >= limit {
			continue
		}
		if !votingMember(obs.config, podID(pod.Name)) || !servingVoter(obs, pod) || pod.Annotations[build.RevisionAnnotation] == desiredRevision {
			continue
		}
		switch roleOf(obs, pod.Name) {
		case "follower":
			followers = append(followers, pod)
		case "leader":
			leaders = append(leaders, pod)
		}
	}
	if len(followers) > 0 {
		return followers[0], bypassPDB, nil
	}
	if len(leaders) > 0 {
		return leaders[0], bypassPDB, nil
	}
	// No candidate. If a committed voter is still stale or not serving, wait;
	// do not report completion. Non-voters are intentionally not rolled.
	for i := range obs.pods {
		pod := &obs.pods[i]
		if pod.DeletionTimestamp != nil || (limit >= 0 && podOrdinal(pod.Name) >= limit) {
			continue
		}
		if !votingMember(obs.config, podID(pod.Name)) {
			continue
		}
		if !servingVoter(obs, pod) || pod.Annotations[build.RevisionAnnotation] != desiredRevision {
			return nil, false, fmt.Errorf("waiting for voting pod %s to sync or become restartable", pod.Name)
		}
	}
	return nil, false, nil
}

func planHash(zk *v1alpha1.ZookeeperCluster, res *build.Resources) string {
	if res == nil || res.StatefulSet == nil {
		return ""
	}
	revision := res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation]
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%s:%s", zk.UID, zk.Generation, revision, res.ConfigHash)))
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
	if op.Phase == v1alpha1.OperationPhaseFailed && op.Message == err.Error() {
		return op
	}
	now := metav1.Now()
	op.Phase = v1alpha1.OperationPhaseFailed
	op.CompletedAt = &now
	op.Message = err.Error()
	return op
}
