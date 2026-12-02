package controller

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

func desiredSts(revision, configHash string) *appsv1.StatefulSet {
	replicas := int32(3)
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
	victim, err := r.chooseRolloutVictim(obs, desiredSts("new", "c"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if victim == nil || victim.Name != "zk-0" {
		t.Fatalf("victim = %v, want zk-0 (follower first)", victim)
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
	victim, err := r.chooseRolloutVictim(obs, desiredSts("new", "c"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if victim == nil || victim.Name != "zk-1" {
		t.Fatalf("victim = %v, want zk-1 (leader last)", victim)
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
	if _, err := r.chooseRolloutVictim(obs, desiredSts("new", "c")); err == nil {
		t.Fatal("expected an error while a pod is not ready")
	}
}

func TestChooseRolloutVictimProtectsSingleNode(t *testing.T) {
	r := &ClusterReconciler{}
	obs := &observed{
		config:  &ensemble.Config{Members: []ensemble.Member{{ID: 1, Host: "zk-0"}}},
		members: []ensemble.MemberStatus{{ID: 1, PodName: "zk-0", Role: "leader", Reachable: true, Synced: true}},
		pods:    []corev1.Pod{stalePod("zk-0", "old", "c", true)},
	}
	if victim, err := r.chooseRolloutVictim(obs, desiredSts("new", "c")); victim != nil || err == nil {
		t.Fatalf("single-node rollout leaves no quorum: victim=%v error=%v", victim, err)
	}
}

func TestChooseRolloutVictimDoesNotCountNonVoters(t *testing.T) {
	r := &ClusterReconciler{}
	obs := rolloutObserved(map[string]string{"zk-0": "follower", "zk-1": "leader", "zk-2": "follower"})
	obs.config.Members[2].ID = 9
	obs.pods = []corev1.Pod{
		stalePod("zk-0", "old", "c", true), stalePod("zk-1", "old", "c", true), stalePod("zk-2", "old", "c", true),
	}
	if victim, err := r.chooseRolloutVictim(obs, desiredSts("new", "c")); victim != nil || err == nil {
		t.Fatalf("non-voter must not increase disruption headroom: victim=%v error=%v", victim, err)
	}
}
