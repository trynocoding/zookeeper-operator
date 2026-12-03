package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, corev1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

func ownedClaim(zkName, namespace string, labels map[string]string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: zkName, Namespace: namespace, Labels: labels,
	}}
}

func TestCheckBootstrapPVCsAllowsRecordedRecovery(t *testing.T) {
	ctx := context.Background()
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Status.RecoveryReplicas = 3
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)
	kube := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(
		ownedClaim("data-zk-0", zk.Namespace, labels),
		ownedClaim("data-zk-1", zk.Namespace, labels),
		ownedClaim("data-zk-2", zk.Namespace, labels),
	).Build()
	r := &ClusterReconciler{Client: kube}
	if err := r.checkBootstrapPVCs(ctx, zk); err != nil {
		t.Fatalf("recorded recovery must allow the cluster's PVCs: %v", err)
	}
	zk.Status.RecoveryReplicas = 0
	if err := r.checkBootstrapPVCs(ctx, zk); err == nil {
		t.Fatal("a PVC without a trusted recovery record must block bootstrap")
	}
}

func TestCheckBootstrapPVCsRejectsMissingRecordedPVC(t *testing.T) {
	ctx := context.Background()
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Status.RecoveryReplicas = 3
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)
	kube := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(
		ownedClaim("data-zk-0", zk.Namespace, labels),
		ownedClaim("data-zk-1", zk.Namespace, labels),
	).Build()
	r := &ClusterReconciler{Client: kube}
	err := r.checkBootstrapPVCs(ctx, zk)
	if err == nil || !strings.Contains(err.Error(), "requires PVC data-zk-2 to exist") {
		t.Fatalf("missing recovery PVC error = %v", err)
	}
}

func TestCheckBootstrapPVCsRejectsForeignRecordedPVC(t *testing.T) {
	ctx := context.Background()
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Status.RecoveryReplicas = 3
	labels := build.VolumeClaimLabels(zk)
	owned := build.VolumeClaimLabels(zk)
	owned[build.ClusterUIDLabel] = string(zk.UID)
	kube := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(
		ownedClaim("data-zk-0", zk.Namespace, owned),
		ownedClaim("data-zk-1", zk.Namespace, labels),
		ownedClaim("data-zk-2", zk.Namespace, owned),
	).Build()
	r := &ClusterReconciler{Client: kube}
	if err := r.checkBootstrapPVCs(ctx, zk); err == nil {
		t.Fatal("an unowned PVC must block recorded recovery")
	}
}

func TestCheckBootstrapPVCsSkipsEphemeralVolumes(t *testing.T) {
	ctx := context.Background()
	zk := testZk(3)
	zk.Spec.Storage.Data.Ephemeral = true
	zk.Status.RecoveryReplicas = 3
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := r.checkBootstrapPVCs(ctx, zk); err != nil {
		t.Fatalf("ephemeral data volume must not require a PVC: %v", err)
	}
}

func TestCheckBootstrapPVCsRejectsOutOfRangeRecovery(t *testing.T) {
	ctx := context.Background()
	zk := testZk(3)
	zk.Status.RecoveryReplicas = 256
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := r.checkBootstrapPVCs(ctx, zk); err == nil {
		t.Fatal("an out-of-range recoveryReplicas must be rejected")
	}
	zk.Status.RecoveryReplicas = -1
	if err := r.checkBootstrapPVCs(ctx, zk); err == nil {
		t.Fatal("a negative recoveryReplicas must be rejected")
	}
}

func TestCheckScaleUpPVCs(t *testing.T) {
	ctx := context.Background()
	zk := testZk(4)
	zk.UID = "cluster-uid"
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)

	for _, tt := range []struct {
		name    string
		pvc     *corev1.PersistentVolumeClaim
		wantErr bool
	}{
		{name: "missing PVC is created by the StatefulSet"},
		{name: "owned PVC is reused", pvc: ownedClaim("data-zk-3", zk.Namespace, labels)},
		{name: "unlabeled PVC is foreign", pvc: ownedClaim("data-zk-3", zk.Namespace, nil), wantErr: true},
		{
			name: "different cluster UID is foreign",
			pvc: ownedClaim("data-zk-3", zk.Namespace, func() map[string]string {
				l := build.VolumeClaimLabels(zk)
				l[build.ClusterUIDLabel] = "other-uid"
				return l
			}()),
			wantErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(testScheme(t))
			if tt.pvc != nil {
				builder = builder.WithObjects(tt.pvc)
			}
			r := &ClusterReconciler{Client: builder.Build()}
			err := r.checkScaleUpPVCs(ctx, zk, build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 3}, "hash"), 3, 4)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestCheckScaleUpPVCsRejectsTerminatingPVC(t *testing.T) {
	ctx := context.Background()
	zk := testZk(4)
	zk.UID = "cluster-uid"
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)
	now := metav1.Now()
	pvc := ownedClaim("data-zk-3", zk.Namespace, labels)
	pvc.Finalizers = []string{"test.zookeeper.operator.io/hold"}
	pvc.DeletionTimestamp = &now
	kube := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pvc).Build()
	r := &ClusterReconciler{Client: kube}
	if err := r.checkScaleUpPVCs(ctx, zk, build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 3}, "hash"), 3, 4); err == nil {
		t.Fatal("a terminating PVC must block scale-up")
	}
}

func TestKeepRunningRevisionRebuildsPinnedStaticConfig(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zooCfg := "tickTime=2000\n"
	logback := "<logback/>"
	hash := build.ConfigHash(zooCfg, logback)
	sts := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 3}, hash)
	staticName := build.StaticConfigMapName(zk, hash)
	res := &build.Resources{
		StatefulSet:  &appsv1.StatefulSet{},
		ConfigHash:   hash,
		StaticConfig: build.StaticConfigMap(zk, hash, zooCfg, logback),
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err != nil {
		t.Fatalf("missing static ConfigMap should be reconstructed: %v", err)
	}
	if res.StaticConfig == nil || res.StaticConfig.Name != staticName ||
		res.StaticConfig.Immutable == nil || !*res.StaticConfig.Immutable {
		t.Fatalf("static ConfigMap not rebuilt: %+v", res.StaticConfig)
	}
	if res.StaticConfig.Data["zoo.cfg"] != zooCfg || res.StaticConfig.Data["logback.xml"] != logback {
		t.Fatalf("static ConfigMap data mismatch: %+v", res.StaticConfig.Data)
	}
}

func TestKeepRunningRevisionUsesExistingPinnedStaticConfig(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zooCfg := "tickTime=2000\n"
	logback := "<logback/>"
	hash := build.ConfigHash(zooCfg, logback)
	sts := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 3}, hash)
	staticName := build.StaticConfigMapName(zk, hash)
	controller := true
	static := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: staticName, Namespace: zk.Namespace,
			Annotations:     map[string]string{"test/existing": "true"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "zookeeper.operator.io/v1alpha1", Kind: "ZookeeperCluster", Name: zk.Name, UID: zk.UID, Controller: &controller}},
		},
		Immutable: boolPtr(true),
		Data:      map[string]string{"zoo.cfg": zooCfg, "logback.xml": logback, "other-key": "not-managed"},
	}
	desiredCfg := "tickTime=3000\n"
	desiredHash := build.ConfigHash(desiredCfg, logback)
	res := &build.Resources{
		StatefulSet:  build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 4}, desiredHash),
		ConfigHash:   desiredHash,
		StaticConfig: build.StaticConfigMap(zk, desiredHash, desiredCfg, logback),
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(static).Build()}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err != nil {
		t.Fatalf("existing static ConfigMap should be reused: %v", err)
	}
	if got := res.StatefulSet.Spec.Template.Annotations[build.ConfigHashAnnotation]; got != hash {
		t.Errorf("published config hash = %q, want %q", got, hash)
	}
	if cm := res.StaticConfig; cm == nil || cm.Name != staticName || cm.Immutable == nil || !*cm.Immutable ||
		len(cm.Data) != 2 || cm.Data["zoo.cfg"] != zooCfg || cm.Data["logback.xml"] != logback ||
		len(cm.ManagedFields) != 0 || len(cm.Annotations) != 0 || len(cm.OwnerReferences) != 0 || cm.ResourceVersion != "" {
		t.Fatalf("expected a fresh apply object with the running config, got %+v", cm)
	}
}

func boolPtr(value bool) *bool { return &value }

func TestKeepRunningRevisionRejectsUnreconstructableStaticConfig(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	sts := build.BuildStatefulSet(build.BuildInput{Cluster: zk, Replicas: 3}, build.ConfigHash("running", "config"))
	desiredHash := build.ConfigHash("desired", "config")
	res := &build.Resources{
		StatefulSet:  &appsv1.StatefulSet{},
		ConfigHash:   desiredHash,
		StaticConfig: build.StaticConfigMap(zk, desiredHash, "desired", "config"),
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err == nil {
		t.Fatal("an unreconstructable static ConfigMap must return an error")
	}
}
