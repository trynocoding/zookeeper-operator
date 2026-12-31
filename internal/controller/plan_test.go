package controller

import (
	"testing"

	"fmt"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func testZk(replicas int32) *v1alpha1.ZookeeperCluster {
	return &v1alpha1.ZookeeperCluster{
		Name: "zk", Namespace: "default",
		Spec: v1alpha1.ZookeeperClusterSpec{
			Replicas: replicas,
			Image:    v1alpha1.ImageSpec{Repository: "zookeeper", Tag: "3.9.7"},
		},
	}
}

func testSts(replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		Name: "zk", Namespace: "default",
		Spec: appsv1.StatefulSetSpec{Replicas: &replicas},
	}
}

func planObserved(r *ClusterReconciler, zk *v1alpha1.ZookeeperCluster, replicas, voters, serving int32) *observed {
	obs := &observed{sts: testSts(replicas), config: &ensemble.Config{Version: 42}}
	for id := int32(1); id <= voters; id++ {
		obs.config.Members = append(obs.config.Members, member(id, zk, r.ClusterDomain))
	}
	for id := int32(1); id <= serving; id++ {
		name := fmt.Sprintf("%s-%d", zk.Name, id-1)
		role := "follower"
		if id == 1 {
			role = "leader"
		}
		obs.pods = append(obs.pods, readyPod(name, "h"))
		obs.members = append(obs.members, ensemble.MemberStatus{
			ID: id, PodName: name, Role: role, Reachable: true, Synced: true,
		})
	}
	return obs
}

func TestPlanMembershipTransitions(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	for _, tt := range []struct {
		name                                          string
		current, voters, serving, target, pendingJoin int32
		kind                                          actionKind
		replicas                                      int32
	}{
		{"record join before starting second pod", 1, 1, 1, 2, 0, actionSaveJoin, 1},
		{"start new ordinal after recording join", 1, 1, 1, 2, 2, actionResize, 2},
		{"wait while second pod is missing", 2, 1, 1, 2, 2, actionWait, 2},
		{"commit only after second pod serves", 2, 1, 2, 2, 2, actionAddMember, 2},
		{"wait with fourth pod absent before planning fifth", 4, 3, 3, 5, 4, actionWait, 4},
		{"clear intent after fourth vote committed and serving", 4, 4, 4, 5, 4, actionClearJoin, 4},
		{"exclude unready voter after prior version reconfiguration", 4, 4, 3, 5, 0, actionWait, 4},
		{"prepare to remove highest ordinal", 5, 5, 5, 3, 0, actionRemoveMember, 5},
		{"shrink only in the barrier action", 5, 4, 5, 3, 0, actionShrink, 4},
		{"wait if a new voter is committed without a join checkpoint", 3, 4, 3, 5, 0, actionWait, 3},
		{"wait for the removed fourth pod to exit", 3, 3, 4, 3, 0, actionWait, 3},
		{"cancel pending join when target shrinks", 4, 3, 3, 3, 4, actionClearJoin, 4},
		{"steady state", 3, 3, 3, 3, 0, actionNone, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			zk := testZk(tt.target)
			zk.Status.PendingJoin = tt.pendingJoin
			obs := planObserved(r, zk, tt.current, tt.voters, tt.serving)
			got := r.plan(zk, obs)
			if got.kind != tt.kind || got.stsReplicas != tt.replicas {
				t.Fatalf("plan=%+v, want %s/%d", got, tt.kind, tt.replicas)
			}
		})
	}
}

func TestPlanStopAndRecoverCommittedMembership(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(1)
	zk.Spec.Operation.Stopped = true
	obs := planObserved(r, zk, 3, 3, 3)
	if got := r.plan(zk, obs); got.kind != actionSaveRecovery || got.stsReplicas != 3 {
		t.Fatalf("stop without recovery checkpoint: %+v", got)
	}
	zk.Status.RecoveryReplicas, zk.Status.RecoveryVersion = 3, "2a"
	if got := r.plan(zk, obs); got.kind != actionResize || got.stsReplicas != 0 {
		t.Fatalf("stop with recovery checkpoint: %+v", got)
	}
	zk.Spec.Operation.Stopped = false
	obs = &observed{sts: testSts(0)}
	if got := r.plan(zk, obs); got.kind != actionResize || got.stsReplicas != 3 {
		t.Fatalf("resume should start the original three peers: %+v", got)
	}
	if got := r.plan(zk, planObserved(r, zk, 3, 3, 3)); got.kind != actionClearRecovery {
		t.Fatalf("recovery should finish before adjusting the target: %+v", got)
	}
	zk.Status.RecoveryReplicas = 0
	if got := r.plan(zk, obs); got.kind != actionWait || got.stsReplicas != 0 {
		t.Fatalf("stopped workload with no recovery checkpoint should wait: %+v", got)
	}
}

func TestPlanWaitsForExpectedMembers(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	obs := planObserved(r, zk, 3, 3, 3)
	obs.config.Members[2] = member(9, zk, r.ClusterDomain)
	if got := r.plan(zk, obs); got.kind != actionWait || got.stsReplicas != 3 {
		t.Fatalf("planner accepted foreign member: %+v", got)
	}
	obs.config = nil
	obs.pods = []corev1.Pod{}
	if got := r.plan(zk, obs); got.kind != actionWait || got.stsReplicas != 3 {
		t.Fatalf("planner changed replicas with no membership: %+v", got)
	}
	if got := r.plan(zk, &observed{}); got.kind != actionBootstrap || got.stsReplicas != 3 {
		t.Fatalf("new cluster failed to bootstrap: %+v", got)
	}
}

func TestPlanStopsWithQuorumWhenVoterIsMissing(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(1)
	zk.Spec.Operation.Stopped = true
	// Two of three voters are serving, including the leader: quorum is available.
	obs := planObserved(r, zk, 3, 3, 2)
	if got := r.plan(zk, obs); got.kind != actionSaveRecovery || got.stsReplicas != 3 {
		t.Fatalf("stop should record committed membership with quorum: %+v", got)
	}
	// Without a voting quorum the operator must wait before recording.
	obs = planObserved(r, zk, 3, 3, 1)
	if got := r.plan(zk, obs); got.kind != actionWait {
		t.Fatalf("stop without quorum should wait: %+v", got)
	}
}

func TestPlanRecoversRecordedMembershipWithoutStatefulSet(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(5)
	zk.Status.RecoveryReplicas, zk.Status.RecoveryVersion = 3, "2a"
	if got := r.plan(zk, &observed{}); got.kind != actionResize || got.stsReplicas != 3 {
		t.Fatalf("recovery should recreate the recorded membership: %+v", got)
	}
}

func TestSeedUsesRecoveryReplicasWithoutStatefulSet(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(5)
	zk.Status.RecoveryReplicas = 2
	members, err := r.seed(zk, &observed{})
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 2 || members[0].ID != 1 || members[1].ID != 2 {
		t.Fatalf("seed = %+v, want the recorded two members", members)
	}
}

func TestDisruptionFloorProtectsUnsyncedVoter(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	obs := &observed{sts: testSts(3), config: &ensemble.Config{Version: 42}}
	for id := int32(1); id <= 3; id++ {
		obs.config.Members = append(obs.config.Members, member(id, zk, r.ClusterDomain))
		name := fmt.Sprintf("%s-%d", zk.Name, id-1)
		obs.pods = append(obs.pods, readyPod(name, "h"))
		status := ensemble.MemberStatus{ID: id, PodName: name, Role: "follower", Reachable: true, Synced: true}
		if id == 1 {
			status.Role = "leader"
		}
		if id == 3 {
			status.Synced = false
		}
		obs.members = append(obs.members, status)
	}
	if got := disruptionFloor(zk, obs, 3); got != 3 {
		t.Fatalf("disruption floor = %d, want 3 when one Ready voter is not synced", got)
	}
}

func TestDisruptionFloorBlocksNotReadyEvictionWithoutVerifiedQuorum(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	for _, tc := range []struct {
		name          string
		ready, pods   int32
		unowned, want int32
	}{
		{"one Ready", 1, 3, 0, 4},
		{"two Ready, only one verified", 2, 3, 0, 4},
		{"all Ready, only one verified", 3, 3, 0, 4},
		{"one pod still missing", 1, 2, 0, 4},
		{"unowned pod matching the selector", 1, 3, 1, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obs := planObserved(r, zk, 3, 3, tc.ready)
			obs.unownedPods = tc.unowned
			for i := 1; i < len(obs.members); i++ {
				obs.members[i].Synced = false
			}
			for ordinal := tc.ready; ordinal < tc.pods; ordinal++ {
				obs.pods = append(obs.pods, stalePod(fmt.Sprintf("zk-%d", ordinal), "old", "h", false))
			}
			if got := disruptionFloor(zk, obs, 3); got != tc.want {
				t.Fatalf("disruption floor = %d, want %d while only one committed voter is verified", got, tc.want)
			}
		})
	}
}

func TestDisruptionFloorWithoutCommittedConfiguration(t *testing.T) {
	zk := testZk(3)
	obs := &observed{sts: testSts(3), unownedPods: 1}
	if got := disruptionFloor(zk, obs, 3); got != 5 {
		t.Fatalf("disruption floor = %d, want 5 while the committed configuration is unknown", got)
	}
}

func TestDisruptionFloorIgnoresTerminatingPod(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	obs := planObserved(r, zk, 3, 3, 3)
	now := metav1.Now()
	obs.pods[2].DeletionTimestamp = &now
	if got := disruptionFloor(zk, obs, 3); got != 2 {
		t.Fatalf("disruption floor = %d, want 2 when a terminating pod is not counted as healthy", got)
	}
}

func TestDisruptionFloorUsesCommittedMembership(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	for _, tt := range []struct {
		name       string
		sts, votes int32
		desired    int32
		unowned    int32
		want       int32
	}{
		{"healthy stable cluster", 3, 3, 3, 0, 2},
		{"downsizing before reconfiguration", 5, 5, 3, 0, 5},
		{"downsizing after first reconfiguration", 5, 4, 3, 0, 5},
		{"matching unowned pod", 3, 3, 3, 1, 3},
		{"deferred membership keeps the stable floor", 5, 5, 5, 0, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			obs := planObserved(r, zk, tt.sts, tt.votes, tt.votes)
			obs.unownedPods = tt.unowned
			if got := disruptionFloor(zk, obs, tt.desired); got != tt.want {
				t.Fatalf("disruption floor=%d, want %d", got, tt.want)
			}
		})
	}
}

func TestPlanResumesInterruptedShrinkFromLiveState(t *testing.T) {
	zk := testZk(3)
	// A restart may lose the status update for the most recent side effect.
	// Recreate the reconciler at each step, without any recorded operation.
	check := func(obs *observed, kind actionKind, replicas, removeID int32) {
		t.Helper()
		r := &ClusterReconciler{ClusterDomain: "cluster.local"}
		if got := r.plan(zk, obs); got.kind != kind || got.stsReplicas != replicas || got.removeID != removeID {
			t.Fatalf("got %+v, want %s with %d replicas and removeID %d", got, kind, replicas, removeID)
		}
	}
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	// Removal committed, but the old Pod is gone and its successor isn't ready.
	obs := planObserved(r, zk, 5, 4, 4)
	obs.pods = append(obs.pods, corev1.Pod{Name: "zk-4"})
	check(obs, actionShrink, 4, 0)
	// StatefulSet patch committed, but the old ordinal is still terminating.
	obs.sts = testSts(4)
	now := metav1.Now()
	obs.pods[4].DeletionTimestamp = &now
	check(obs, actionWait, 4, 0)
	obs.pods = obs.pods[:4]
	check(obs, actionRemoveMember, 4, 4)
}
