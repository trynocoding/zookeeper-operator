package controller

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func testZk(replicas int32) *v1alpha1.ZookeeperCluster {
	return &v1alpha1.ZookeeperCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "zk", Namespace: "default"},
		Spec: v1alpha1.ZookeeperClusterSpec{
			Replicas: replicas,
			Image:    v1alpha1.ImageSpec{Repository: "zookeeper", Tag: "3.9.7"},
		},
	}
}

func testSts(replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "zk", Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
	}
}

func testConfig(ids ...int32) *ensemble.Config {
	cfg := &ensemble.Config{Version: 42}
	for _, id := range ids {
		cfg.Members = append(cfg.Members, ensemble.Member{ID: id, Host: "zk-host", Role: "participant"})
	}
	return cfg
}

func TestPlanBootstrap(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{})
	if plan.kind != actionBootstrap || plan.stsReplicas != 3 {
		t.Fatalf("plan = %+v, want bootstrap/3", plan)
	}
}

func TestPlanWithoutConfigDoesNotScale(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(5), &observed{sts: testSts(3)})
	if plan.kind != actionNone || plan.stsReplicas != 3 {
		t.Fatalf("plan = %+v, want none/3", plan)
	}
}

func TestPlanStopped(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	zk := testZk(3)
	zk.Spec.Operation.Stopped = true
	plan := r.plan(zk, &observed{sts: testSts(3), config: testConfig(1, 2, 3)})
	if plan.kind != actionNone || plan.stsReplicas != 0 {
		t.Fatalf("plan = %+v, want none/0", plan)
	}
}

func TestPlanScaleUp(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(5), &observed{sts: testSts(3), config: testConfig(1, 2, 3)})
	if plan.kind != actionAddMember {
		t.Fatalf("kind = %s, want AddMember", plan.kind)
	}
	if plan.member.ID != 4 {
		t.Fatalf("member id = %d, want 4", plan.member.ID)
	}
	if plan.stsReplicas != 3 {
		t.Fatalf("stsReplicas = %d, want 3 (no scale before reconfig)", plan.stsReplicas)
	}
}

func TestPlanFinishScaleUp(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(5), &observed{sts: testSts(3), config: testConfig(1, 2, 3, 4)})
	if plan.kind != actionNone || plan.stsReplicas != 4 {
		t.Fatalf("plan = %+v, want none/4", plan)
	}
}

func TestPlanScaleDown(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{sts: testSts(5), config: testConfig(1, 2, 3, 4, 5)})
	if plan.kind != actionRemoveMember || plan.removeID != 5 {
		t.Fatalf("plan = %+v, want RemoveMember/5", plan)
	}
	if plan.stsReplicas != 5 {
		t.Fatalf("stsReplicas = %d, want 5 (no scale before reconfig)", plan.stsReplicas)
	}
}

func TestPlanFinishScaleDown(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{sts: testSts(5), config: testConfig(1, 2, 3, 4)})
	if plan.kind != actionNone || plan.stsReplicas != 4 {
		t.Fatalf("plan = %+v, want none/4", plan)
	}
}

func TestPlanStable(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{sts: testSts(3), config: testConfig(1, 2, 3)})
	if plan.kind != actionNone || plan.stsReplicas != 3 {
		t.Fatalf("plan = %+v, want none/3", plan)
	}
}

func TestPlanReusesGaps(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{sts: testSts(2), config: testConfig(1, 3)})
	if plan.kind != actionAddMember || plan.member.ID != 2 {
		t.Fatalf("plan = %+v, want AddMember/2", plan)
	}
}

func TestPlanResumesFromZero(t *testing.T) {
	r := &ClusterReconciler{ClusterDomain: "cluster.local"}
	plan := r.plan(testZk(3), &observed{sts: testSts(0), config: testConfig(1, 2, 3)})
	if plan.kind != actionBootstrap || plan.stsReplicas != 3 {
		t.Fatalf("plan = %+v, want bootstrap/3", plan)
	}
}
