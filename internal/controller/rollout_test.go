package controller

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func stalePod(name, revision, configHash string, ready bool) corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Annotations: map[string]string{
				build.RevisionAnnotation:   revision,
				build.ConfigHashAnnotation: configHash,
			},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}},
	}
}

func crashedPod(name, revision string) corev1.Pod {
	pod := stalePod(name, revision, "c", false)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: build.ZookeeperContainerName,
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
	}}
	return pod
}

func desiredSts(revision, configHash string) *appsv1.StatefulSet {
	return desiredStsN(revision, configHash, 3)
}

func desiredStsN(revision, configHash string, replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
					build.RevisionAnnotation:   revision,
					build.ConfigHashAnnotation: configHash,
				}},
			},
		},
	}
}

func rolloutObserved(roles map[string]string) *observed {
	obs := &observed{
		config: &ensemble.Config{Members: []ensemble.Member{
			{ID: 1, Host: "zk-0"}, {ID: 2, Host: "zk-1"}, {ID: 3, Host: "zk-2"},
		}},
	}
	for _, name := range []string{"zk-0", "zk-1", "zk-2"} {
		obs.members = append(obs.members, ensemble.MemberStatus{
			ID: podID(name), PodName: name, Role: roles[name], Reachable: true, Synced: true,
		})
	}
	return obs
}

func TestChooseRolloutVictimPrefersFollower(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		stalePod("zk-2", "new", "c", true),
	}
	victim, bypass, err := r.chooseRolloutVictim(testZk(3), obs, desiredSts("new", "c"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if victim == nil || victim.Name != "zk-0" || bypass {
		t.Fatalf("victim = %v bypass=%v, want zk-0 via eviction", victim, bypass)
	}
}

func TestChooseRolloutVictimLeaderLast(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "new", "c", true),
		stalePod("zk-1", "old", "c", true),
		stalePod("zk-2", "new", "c", true),
	}
	victim, bypass, err := r.chooseRolloutVictim(testZk(3), obs, desiredSts("new", "c"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if victim == nil || victim.Name != "zk-1" || bypass {
		t.Fatalf("victim = %v bypass=%v, want zk-1 via eviction", victim, bypass)
	}
}

func TestChooseRolloutVictimWaitsForReady(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		stalePod("zk-2", "old", "c", false),
	}
	victim, _, err := r.chooseRolloutVictim(testZk(3), obs, desiredSts("new", "c"))
	if victim != nil || err == nil {
		t.Fatalf("a not-Ready voter without local failure evidence must not be restarted: victim=%v error=%v", victim, err)
	}
}

func TestChooseRolloutVictimProtectsSingleNode(t *testing.T) {
	r := &ClusterReconciler{}
	obs := &observed{
		sts:     testSts(1),
		config:  &ensemble.Config{Members: []ensemble.Member{{ID: 1, Host: "zk-0"}}},
		members: []ensemble.MemberStatus{{ID: 1, PodName: "zk-0", Role: "leader", Reachable: true, Synced: true}},
		pods:    []corev1.Pod{stalePod("zk-0", "old", "c", true)},
	}
	zk := testZk(1)
	if victim, _, err := r.chooseRolloutVictim(zk, obs, desiredStsN("new", "c", 1)); victim != nil || err == nil {
		t.Fatalf("single-node rollout leaves no quorum: victim=%v error=%v", victim, err)
	}
	zk.Annotations = map[string]string{build.AllowDowntimeRestartAnnotation: "true"}
	victim, bypass, err := r.chooseRolloutVictim(zk, obs, desiredStsN("new", "c", 1))
	if err != nil {
		t.Fatalf("explicit downtime should allow the restart: %v", err)
	}
	if victim == nil || victim.Name != "zk-0" || !bypass {
		t.Fatalf("victim = %v bypass=%v, want zk-0 via direct delete", victim, bypass)
	}
}

func TestChooseRolloutVictimDoesNotCountNonVoters(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.config.Members[2].ID = 9
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true), stalePod("zk-1", "old", "c", true), stalePod("zk-2", "old", "c", true),
	}
	if victim, _, err := r.chooseRolloutVictim(testZk(3), obs, desiredSts("new", "c")); victim != nil || err == nil {
		t.Fatalf("non-voter must not increase disruption headroom: victim=%v error=%v", victim, err)
	}
}

func TestChooseRolloutVictimRestartsCrashedStalePod(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.members[2].Reachable = false
	obs.members[2].Synced = false
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		crashedPod("zk-2", "new"),
	}
	victim, bypass, err := r.chooseRolloutVictim(testZk(3), obs, desiredSts("old", "c"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if victim == nil || victim.Name != "zk-2" || !bypass {
		t.Fatalf("victim = %v bypass=%v, want crashed zk-2 via direct delete", victim, bypass)
	}
}

func TestChooseRolloutVictimWaitsBelowQuorumWithoutAnnotation(t *testing.T) {
	r := &ClusterReconciler{}
	obs := &observed{
		sts:     testSts(2),
		config:  &ensemble.Config{Members: []ensemble.Member{{ID: 1, Host: "zk-0"}, {ID: 2, Host: "zk-1"}}},
		members: []ensemble.MemberStatus{{ID: 1, PodName: "zk-0", Role: "leader", Reachable: true, Synced: true}},
		pods: []corev1.Pod{
			stalePod("zk-0", "old", "c", true),
			crashedPod("zk-1", "new"),
		},
	}
	victim, _, err := r.chooseRolloutVictim(testZk(2), obs, desiredStsN("old", "c", 2))
	if victim != nil || err == nil {
		t.Fatalf("below-quorum restart requires explicit downtime: victim=%v error=%v", victim, err)
	}
	zk := testZk(2)
	zk.Annotations = map[string]string{build.AllowDowntimeRestartAnnotation: "true"}
	victim, bypass, err := r.chooseRolloutVictim(zk, obs, desiredStsN("old", "c", 2))
	if err != nil || victim == nil || victim.Name != "zk-1" || !bypass {
		t.Fatalf("annotation should allow the restart: victim=%v bypass=%v error=%v", victim, bypass, err)
	}
}

func TestRevisionHasServingVoter(t *testing.T) {
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.members[2].Synced = false
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		crashedPod("zk-2", "new"),
	}
	if !revisionHasServingVoter(obs, "old") {
		t.Fatal("a revision serving on a voter must be rollback-capable")
	}
	if revisionHasServingVoter(obs, "new") {
		t.Fatal("a revision that is not serving on any voter must not be rollback-capable")
	}
	if revisionHasServingVoter(&observed{}, "old") {
		t.Fatal("missing config must not be rollback-capable")
	}
	obs.config.Members = obs.config.Members[:2]
	obs.pods[2] = stalePod("zk-2", "new", "c", true)
	obs.members[2].Synced = true
	if revisionHasServingVoter(obs, "new") {
		t.Fatal("a synchronized joining pod outside the committed membership is not proof")
	}
}

func TestCanForceRollout(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	obs := &observed{sts: testSts(3), config: &ensemble.Config{Version: 42}}
	for id := int32(1); id <= 3; id++ {
		obs.config.Members = append(obs.config.Members, member(id, zk, r.ClusterDomain))
	}
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		crashedPod("zk-2", "new"),
	}
	obs.members = []ensemble.MemberStatus{
		{ID: 1, PodName: "zk-0", Role: "leader", Reachable: true, Synced: true},
		{ID: 2, PodName: "zk-1", Role: "follower", Reachable: true, Synced: true},
		{ID: 3, PodName: "zk-2", Role: "follower", Reachable: false, Synced: false},
	}
	plan := plannedAction{kind: actionWait, stsReplicas: 3}
	if !r.canForceRollout(zk, obs, plan, "old") {
		t.Fatal("a waiting plan with a crashed stale pod should be forceable")
	}
	if r.canForceRollout(zk, obs, plannedAction{kind: actionResize, stsReplicas: 3}, "old") {
		t.Fatal("a membership action must not be overridden by a forced rollout")
	}
	zk.Status.RecoveryReplicas = 3
	if r.canForceRollout(zk, obs, plan, "old") {
		t.Fatal("recovery must not be overridden by a forced rollout")
	}
}

func TestCanForceRolloutRequiresVerifiedReplacement(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(5)
	obs := planObserved(r, zk, 5, 5, 3)
	for i := range obs.pods {
		obs.pods[i].Annotations[build.RevisionAnnotation] = "old"
	}
	obs.pods = append(obs.pods, crashedPod("zk-3", "bad"), crashedPod("zk-4", "old"))
	plan := r.plan(zk, obs)
	if plan.kind != actionWait {
		t.Fatalf("plan = %+v, want wait", plan)
	}
	if r.canForceRollout(zk, obs, plan, "bad") {
		t.Fatal("a published but unverified revision must not replace a stale pod")
	}
	if victim, _, err := r.chooseRolloutVictim(zk, obs, desiredStsN("bad", "c", 5)); victim != nil || err == nil {
		t.Fatalf("unverified revision: victim=%v, err=%v; want to wait", victim, err)
	}
	zk.Annotations = map[string]string{build.AllowDowntimeRestartAnnotation: "true"}
	if r.canForceRollout(zk, obs, plan, "bad") {
		t.Fatal("opting into downtime does not verify the replacement revision")
	}
	if !r.canForceRollout(zk, obs, plan, "old") {
		t.Fatal("a rollback to a revision serving on a voter should allow targeted recovery")
	}
}

func TestShouldPrioritizeMembership(t *testing.T) {
	r := &ClusterReconciler{}
	single := &observed{
		sts:     testSts(1),
		config:  &ensemble.Config{Members: []ensemble.Member{{ID: 1, Host: "zk-0"}}},
		members: []ensemble.MemberStatus{{ID: 1, PodName: "zk-0", Role: "leader", Reachable: true, Synced: true}},
		pods:    []corev1.Pod{stalePod("zk-0", "old", "c", true)},
	}
	zk := testZk(3)
	zk.Status.Operation = v1alpha1.OperationStatus{Type: v1alpha1.OperationTypeUpgrade, Phase: v1alpha1.OperationPhaseRolling}

	if !r.shouldPrioritizeMembership(zk, single, plannedAction{kind: actionSaveJoin, stsReplicas: 1}) {
		t.Fatal("single-node scale-up must be allowed to create quorum headroom")
	}
	if !r.shouldPrioritizeMembership(zk, single, plannedAction{kind: actionResize, stsReplicas: 2}) {
		t.Fatal("single-node resize must be allowed to create quorum headroom")
	}

	healthy := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	healthy.sts = testSts(3)
	healthy.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true),
		stalePod("zk-1", "old", "c", true),
		stalePod("zk-2", "old", "c", true),
	}
	if r.shouldPrioritizeMembership(zk, healthy, plannedAction{kind: actionSaveJoin, stsReplicas: 3}) {
		t.Fatal("a healthy cluster should finish the rollout before scaling")
	}

	zk.Status.Operation.Phase = v1alpha1.OperationPhaseWaitingForApproval
	if r.shouldPrioritizeMembership(zk, single, plannedAction{kind: actionSaveJoin, stsReplicas: 1}) {
		t.Fatal("manual approval must not be bypassed by recording a pending join")
	}

	zk.Status.Operation.Phase = v1alpha1.OperationPhaseRolling
	if r.shouldPrioritizeMembership(zk, single, plannedAction{kind: actionShrink, stsReplicas: 0}) {
		t.Fatal("shrink must not be prioritized over an active upgrade")
	}
}
