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

func scaleUpSTS(withUID bool) *appsv1.StatefulSet {
	labels := map[string]string{"app.kubernetes.io/name": "zookeeper"}
	if withUID {
		labels[build.ClusterUIDLabel] = "cluster-uid"
	}
	return &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{
		VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
			ObjectMeta: metav1.ObjectMeta{Name: build.DataVolumeName, Labels: labels},
		}},
	}}
}

func TestCheckScaleUpPVCs(t *testing.T) {
	ctx := context.Background()
	zk := testZk(4)
	zk.UID = "cluster-uid"
	labels := build.VolumeClaimLabels(zk)
	labels[build.ClusterUIDLabel] = string(zk.UID)

	for _, tt := range []struct {
		name    string
		sts     *appsv1.StatefulSet
		pvc     *corev1.PersistentVolumeClaim
		wantErr bool
	}{
		{name: "missing PVC is created by the StatefulSet", sts: scaleUpSTS(true)},
		{name: "owned PVC is reused", sts: scaleUpSTS(true), pvc: ownedClaim("data-zk-3", zk.Namespace, labels)},
		{name: "unlabeled PVC is foreign", sts: scaleUpSTS(true), pvc: ownedClaim("data-zk-3", zk.Namespace, map[string]string{}), wantErr: true},
		{
			name: "different cluster UID is foreign",
			sts:  scaleUpSTS(true),
			pvc: ownedClaim("data-zk-3", zk.Namespace, func() map[string]string {
				l := build.VolumeClaimLabels(zk)
				l[build.ClusterUIDLabel] = "other-uid"
				return l
			}()),
			wantErr: true,
		},
		{name: "legacy template allows creating a missing PVC", sts: scaleUpSTS(false)},
		{name: "legacy template rejects an unlabeled PVC", sts: scaleUpSTS(false), pvc: ownedClaim("data-zk-3", zk.Namespace, nil), wantErr: true},
		{name: "legacy template accepts a confirmed PVC", sts: scaleUpSTS(false), pvc: ownedClaim("data-zk-3", zk.Namespace, labels)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(testScheme(t))
			if tt.pvc != nil {
				builder = builder.WithObjects(tt.pvc)
			}
			r := &ClusterReconciler{Client: builder.Build()}
			err := r.checkScaleUpPVCs(ctx, zk, tt.sts, 3, 4)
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
	if err := r.checkScaleUpPVCs(ctx, zk, scaleUpSTS(true), 3, 4); err == nil {
		t.Fatal("a terminating PVC must block scale-up")
	}
}

func TestKeepRunningRevisionRecreatesMissingConfigMap(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	kube := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	r := &ClusterReconciler{Client: kube}

	sts := testSts(3)
	sts.Spec.Template = corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		build.RevisionAnnotation:   "rev-1",
		build.ConfigHashAnnotation: "hash-1",
	}}}
	res := &build.Resources{
		ConfigMap: &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: build.ConfigMapName(zk), Namespace: zk.Namespace},
			Data:       map[string]string{"zoo.cfg": "desired", "logback.xml": "desired"},
		},
		StatefulSet:  &appsv1.StatefulSet{},
		StaticConfig: &corev1.ConfigMap{},
	}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err != nil {
		t.Fatalf("a missing ConfigMap must not block reconciliation: %v", err)
	}
	if res.ConfigMap.Data["zoo.cfg"] != "desired" {
		t.Fatalf("desired config was not kept: %+v", res.ConfigMap.Data)
	}
	if got := res.StatefulSet.Spec.Template.Annotations[build.ConfigHashAnnotation]; got != "hash-1" {
		t.Fatalf("config hash = %q, want the running revision's hash", got)
	}
	if res.StaticConfig != nil {
		t.Fatal("a template without a static-config volume must not publish a static ConfigMap")
	}
}

func TestKeepRunningRevisionRebuildsPinnedStaticConfig(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zooCfg := "tickTime=2000\n"
	logback := "<logback/>"
	hash := build.ConfigHash(zooCfg, logback)
	sts := testSts(3)
	staticName := build.StaticConfigMapName(zk, hash)
	sts.Spec.Template = corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			build.RevisionAnnotation:   "rev-1",
			build.ConfigHashAnnotation: hash,
		}},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: build.StaticConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: staticName},
			}},
		}}},
	}
	res := &build.Resources{
		ConfigMap: &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: build.ConfigMapName(zk), Namespace: zk.Namespace},
			Data:       map[string]string{"zoo.cfg": zooCfg, "logback.xml": logback},
		},
		StatefulSet:  &appsv1.StatefulSet{},
		ConfigHash:   hash,
		StaticConfig: &corev1.ConfigMap{},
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
	sts := testSts(3)
	staticName := build.StaticConfigMapName(zk, hash)
	sts.Spec.Template = corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			build.RevisionAnnotation:   "rev-1",
			build.ConfigHashAnnotation: hash,
		}},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: build.StaticConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: staticName},
			}},
		}}},
	}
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
	res := &build.Resources{
		ConfigMap: &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: build.ConfigMapName(zk), Namespace: zk.Namespace},
			Data:       map[string]string{"zoo.cfg": zooCfg, "logback.xml": logback},
		},
		StatefulSet:  &appsv1.StatefulSet{},
		ConfigHash:   hash,
		StaticConfig: &corev1.ConfigMap{},
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(static).Build()}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err != nil {
		t.Fatalf("existing static ConfigMap should be reused: %v", err)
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
	hash := build.ConfigHash("running", "config")
	sts := testSts(3)
	staticName := build.StaticConfigMapName(zk, hash)
	sts.Spec.Template = corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			build.RevisionAnnotation:   "rev-1",
			build.ConfigHashAnnotation: hash,
		}},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: build.StaticConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: staticName},
			}},
		}}},
	}
	res := &build.Resources{
		ConfigMap: &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: build.ConfigMapName(zk), Namespace: zk.Namespace},
			Data:       map[string]string{"zoo.cfg": "different", "logback.xml": "different"},
		},
		StatefulSet:  &appsv1.StatefulSet{},
		ConfigHash:   "different-hash",
		StaticConfig: &corev1.ConfigMap{},
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := r.keepRunningRevision(context.Background(), zk, sts, res, false); err == nil {
		t.Fatal("an unreconstructable static ConfigMap must return an error")
	}
}
