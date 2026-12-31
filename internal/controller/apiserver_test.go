package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	webhook "github.com/zookeeper-operator/zookeeper-operator/internal/webhook/v1alpha1"
)

func TestAPIServer(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run against a local envtest API server")
	}
	useExistingCluster := false
	crdPath, err := filepath.Abs("../../config/crd/bases")
	if err != nil {
		t.Fatal(err)
	}
	env := &envtest.Environment{
		BinaryAssetsDirectory: assets,
		UseExistingCluster:    &useExistingCluster,
		CRDDirectoryPaths:     []string{crdPath},
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	cfg.Timeout = 10 * time.Second
	scheme := testScheme(t)
	if err := storagev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := policyv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kube, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	r := &ClusterReconciler{Client: kube, Scheme: scheme, ClusterDomain: "cluster.local"}
	t.Run("protect joining pod before scaling", func(t *testing.T) { testJoinBudget(t, r) })
	t.Run("preserve concurrent finalizers", func(t *testing.T) { testConcurrentFinalizers(t, r) })
	t.Run("retry expansion conflict", func(t *testing.T) { testExpansionConflict(t, r) })
	t.Run("apply pinned config through resize and recovery", func(t *testing.T) { testApplyPinnedConfig(t, r) })
	t.Run("block drain below verified quorum", func(t *testing.T) { testNotReadyEviction(t, r) })
	t.Run("protect disruption budget when JAAS accounts are missing", func(t *testing.T) {
		testMissingJAASAccountsBudget(t, r)
	})
	t.Run("protect disruption budget and status when the operator credential is missing", func(t *testing.T) {
		testMissingSuperUserBudget(t, r)
	})
	t.Run("apply disabled ports through server-side apply", func(t *testing.T) { testDisabledPortsApply(t, r) })
	t.Run("preserve explicit false and zero values through finalizer patches", func(t *testing.T) {
		testFinalizerPreservesZeroValues(t, r)
	})
	t.Run("preserve explicit false and zero values from a typed client", func(t *testing.T) {
		testTypedClientPreservesZeroValues(t, r)
	})
	t.Run("reject zero termination grace period", func(t *testing.T) {
		testTerminationGracePeriodMustBePositive(t, r)
	})
}

func testMissingSuperUserBudget(t *testing.T, r *ClusterReconciler) {
	ctx := t.Context()
	zk := testZk(3)
	zk.Name = "superuser-budget"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	if err := r.Create(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcile(ctx, zk); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	key := client.ObjectKeyFromObject(zk)
	var stored v1alpha1.ZookeeperCluster
	if err := r.Get(ctx, key, &stored); err != nil {
		t.Fatal(err)
	}
	stored.Status.Members = []v1alpha1.MemberStatus{
		{ID: 1, PodName: zk.Name + "-0", Ready: true, Role: v1alpha1.MemberRoleLeader, Synced: true},
		{ID: 2, PodName: zk.Name + "-1", Ready: true, Role: v1alpha1.MemberRoleFollower, Synced: true},
		{ID: 3, PodName: zk.Name + "-2", Ready: true, Role: v1alpha1.MemberRoleFollower, Synced: true},
	}
	stored.Status.Leader = zk.Name + "-0"
	stored.Status.ReadyReplicas = 3
	stored.Status.Replicas = 3
	stored.Status.Quorum = 2
	if err := r.Status().Update(ctx, &stored); err != nil {
		t.Fatal(err)
	}

	var pdb policyv1.PodDisruptionBudget
	if err := r.Get(ctx, key, &pdb); err != nil {
		t.Fatal(err)
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 2 {
		t.Fatalf("initial budget = %v, want 2", pdb.Spec.MinAvailable)
	}

	var credential corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.SuperUserSecretName(zk)}, &credential); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, &credential); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcile(ctx, &stored); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("expected missing credential error, got %v", err)
	}
	if err := r.Get(ctx, key, &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Status.Members) != 3 || stored.Status.Leader != zk.Name+"-0" ||
		stored.Status.ReadyReplicas != 3 || stored.Status.Replicas != 3 || stored.Status.Quorum != 2 {
		t.Fatalf("observed status was cleared: %+v", stored.Status)
	}
	if !meta.IsStatusConditionFalse(stored.Status.Conditions, ConditionAvailable) {
		t.Fatal("Available must be false when observation failed")
	}
	if c := meta.FindStatusCondition(stored.Status.Conditions, ConditionAvailable); c == nil || c.Reason != "ObservationFailed" {
		t.Fatalf("Available condition = %+v", c)
	}
	if err := r.Get(ctx, key, &pdb); err != nil {
		t.Fatal(err)
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 4 {
		t.Fatalf("budget after observation failure = %v, want 4", pdb.Spec.MinAvailable)
	}
}

func testMissingJAASAccountsBudget(t *testing.T, r *ClusterReconciler) {
	ctx := t.Context()
	zk := testZk(3)
	zk.Name = "jaas-budget"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "jaas-budget-users"}
	accounts := jaasAccounts(zk.Namespace, zk.Spec.ClientAuth.UsersSecretName)
	if err := r.Create(ctx, accounts); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcile(ctx, zk); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	key := client.ObjectKeyFromObject(zk)
	readBudget := func(want int) *policyv1.PodDisruptionBudget {
		t.Helper()
		var budget policyv1.PodDisruptionBudget
		if err := r.Get(ctx, key, &budget); err != nil {
			t.Fatal(err)
		}
		if !ownedObject(&budget, zk) || budget.Spec.MinAvailable == nil || budget.Spec.MinAvailable.IntValue() != want {
			t.Fatalf("budget %s should be owned with minAvailable=%d, got %v", key, want, budget.Spec.MinAvailable)
		}
		return &budget
	}
	readBudget(2)
	var before appsv1.StatefulSet
	if err := r.Get(ctx, key, &before); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, accounts); err != nil {
		t.Fatal(err)
	}
	reconcileMissingAccounts := func() {
		t.Helper()
		if _, err := r.reconcile(ctx, zk); err == nil || !strings.Contains(err.Error(), "reading SASL accounts Secret") {
			t.Fatalf("expected missing account error, got %v", err)
		}
	}

	reconcileMissingAccounts()
	budget := readBudget(4)
	higher := intstr.FromInt(5)
	budget.Spec.MinAvailable = &higher
	if err := r.Update(ctx, budget); err != nil {
		t.Fatal(err)
	}
	reconcileMissingAccounts()
	readBudget(5)
	var after appsv1.StatefulSet
	if err := r.Get(ctx, key, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion != before.ResourceVersion {
		t.Fatal("account configuration failure wrote to the StatefulSet")
	}
}

func buildForAPIServer(t *testing.T, zk *v1alpha1.ZookeeperCluster, replicas, floor int32) *build.Resources {
	t.Helper()
	res, err := build.Build(build.BuildInput{Cluster: zk, ClusterDomain: "cluster.local", Replicas: replicas, DisruptionFloor: floor})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func testDisabledPortsApply(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	zk := testZk(3)
	zk.Name = "disabled-ports"
	zk.UID = "a63c87ca-6ef1-49b7-ae13-d46a74bb6895"
	zk.Spec.Config.AdminServer.Port = v1alpha1.DefaultAdminPort
	zk.Spec.Config.Metrics.Port = v1alpha1.DefaultMetricsPort
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	if err := r.apply(ctx, zk, buildForAPIServer(t, zk, 3, 2)); err != nil {
		t.Fatal(err)
	}

	disabled := false
	zk.Spec.Config.AdminServer.Enabled, zk.Spec.Config.Metrics.Enabled = &disabled, &disabled
	zk.Spec.Config.AdminServer.Port, zk.Spec.Config.Metrics.Port = v1alpha1.DefaultClientPort, v1alpha1.DefaultClientPort
	desired := buildForAPIServer(t, zk, 3, 2)
	if err := r.apply(ctx, zk, desired); err != nil {
		t.Fatalf("disable admin and metrics with colliding inactive ports: %v", err)
	}
	var service corev1.Service
	if err := r.Get(ctx, client.ObjectKeyFromObject(desired.HeadlessService), &service); err != nil {
		t.Fatal(err)
	}
	if len(service.Spec.Ports) != 3 {
		t.Errorf("expected only client, quorum and election ports, got %v", service.Spec.Ports)
	}
	var sts appsv1.StatefulSet
	if err := r.Get(ctx, client.ObjectKeyFromObject(desired.StatefulSet), &sts); err != nil {
		t.Fatal(err)
	}
	if ports := sts.Spec.Template.Spec.Containers[0].Ports; len(ports) != 3 {
		t.Errorf("expected only client, quorum and election container ports, got %v", ports)
	}
}

func testApplyPinnedConfig(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	zk := testZk(3)
	zk.UID = "6f99653a-32ab-4802-a10e-fac3bdcb3835"
	zk.Spec.Config.AdminServer.Port = 8080
	zk.Spec.Config.Metrics.Port = 7000
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	running := buildForAPIServer(t, zk, 3, 2)
	if err := r.apply(ctx, zk, running); err != nil {
		t.Fatal(err)
	}
	staticKey := client.ObjectKeyFromObject(running.StaticConfig)
	var static corev1.ConfigMap
	if err := r.Get(ctx, staticKey, &static); err != nil {
		t.Fatal(err)
	}
	if len(static.ManagedFields) == 0 {
		t.Fatal("test requires an existing ConfigMap with server-managed fields")
	}
	staticUID := static.UID
	const foreignAnnotation = "test.zookeeper.operator.io/note"
	setNote := func(note string) error {
		other := &corev1.ConfigMap{
			APIVersion: "v1", Kind: "ConfigMap",
			Name: staticKey.Name, Namespace: staticKey.Namespace,
			Annotations: map[string]string{foreignAnnotation: note},
		}
		return r.Patch(ctx, other, client.Apply, client.FieldOwner("apiserver-test-client"))
	}
	if err := setNote("keep"); err != nil {
		t.Fatal(err)
	}

	stsKey := client.ObjectKeyFromObject(running.StatefulSet)
	zk.Spec.Config.TickTime = 3000
	for _, next := range []int32{4, 3, 0, 3} {
		var liveSTS appsv1.StatefulSet
		if err := r.Get(ctx, stsKey, &liveSTS); err != nil {
			t.Fatal(err)
		}
		if next == 0 {
			zk.Status.RecoveryReplicas = statefulReplicas(&liveSTS)
		}
		from := statefulReplicas(&liveSTS)
		desired := buildForAPIServer(t, zk, next, 3)
		if err := r.keepRunningRevision(ctx, zk, &liveSTS, desired, next == 0); err != nil {
			t.Fatalf("preserving running revision for %d -> %d: %v", from, next, err)
		}
		if err := r.apply(ctx, zk, desired); err != nil {
			t.Fatalf("applying resources for %d -> %d: %v", from, next, err)
		}
		if err := r.Get(ctx, stsKey, &liveSTS); err != nil {
			t.Fatal(err)
		}
		if got := statefulReplicas(&liveSTS); got != next {
			t.Fatalf("applied replica count = %d, want %d", got, next)
		}
		if got := liveSTS.Spec.Template.Annotations[build.ConfigHashAnnotation]; got != running.ConfigHash {
			t.Errorf("published config hash = %q during resize, want %q", got, running.ConfigHash)
		}
	}

	if err := r.Get(ctx, staticKey, &static); err != nil {
		t.Fatal(err)
	}
	if static.UID != staticUID || static.Annotations[foreignAnnotation] != "keep" {
		t.Fatal("pinned ConfigMap must survive resize and recovery with its externally managed annotation intact")
	}
	// The other client must still be able to change its annotation without a conflict.
	if err := setNote("updated"); err != nil {
		t.Fatalf("annotation field ownership was taken by the operator: %v", err)
	}
}

func testFinalizerPreservesZeroValues(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// Create the object as unstructured data, like kubectl does from YAML. A
	// typed Go client would drop false/zero values because of omitempty before
	// the API server sees them.
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "zookeeper.operator.io/v1alpha1",
		"kind":       "ZookeeperCluster",
		"metadata": map[string]any{
			"name":      "zero-values",
			"namespace": "default",
		},
		"spec": map[string]any{
			"replicas": int64(1),
			"config": map[string]any{
				"adminServer":    map[string]any{"enabled": false},
				"metrics":        map[string]any{"enabled": false},
				"maxClientCnxns": int64(0),
			},
			"discovery": map[string]any{"enabled": false},
			"storage": map[string]any{"data": map[string]any{
				"size":      "1Gi",
				"ephemeral": true,
			}},
		},
	}}
	if err := r.Create(ctx, obj); err != nil {
		t.Fatal(err)
	}

	if mode, _, err := unstructured.NestedString(obj.Object, "spec", "availability", "mode"); err != nil || mode != "Preferred" {
		t.Fatalf("omitted availability defaulted to %q: %v", mode, err)
	}
	key := client.ObjectKeyFromObject(obj)
	var fetched v1alpha1.ZookeeperCluster
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.Delete(cleanupCtx, &fetched)
	})

	assertZeroValues := func(stage string) {
		t.Helper()
		if err := r.Get(ctx, key, &fetched); err != nil {
			t.Fatal(err)
		}
		if fetched.Spec.Config.AdminServer.IsEnabled() {
			t.Fatalf("%s: adminServer.enabled was reset to true", stage)
		}
		if fetched.Spec.Config.Metrics.IsEnabled() {
			t.Fatalf("%s: metrics.enabled was reset to true", stage)
		}
		if fetched.Spec.Discovery.IsEnabled() {
			t.Fatalf("%s: discovery.enabled was reset to true", stage)
		}
		if fetched.Spec.Config.MaxClientCnxnsValue() != 0 {
			t.Fatalf("%s: maxClientCnxns = %d, want 0", stage, fetched.Spec.Config.MaxClientCnxnsValue())
		}
	}
	assertZeroValues("create")

	added, err := r.ensureFinalizer(ctx, &fetched)
	if err != nil {
		t.Fatal(err)
	}
	if !added {
		t.Fatal("expected the finalizer to be added")
	}
	assertZeroValues("after adding finalizer")

	if err := r.removeFinalizer(ctx, &fetched); err != nil {
		t.Fatal(err)
	}
	assertZeroValues("after removing finalizer")
}

func testTypedClientPreservesZeroValues(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	zk := &v1alpha1.ZookeeperCluster{
		Name: "typed-zero-values", Namespace: "default",
		Spec: v1alpha1.ZookeeperClusterSpec{
			Replicas: 1,
			Config: v1alpha1.ConfigSpec{
				AdminServer:    v1alpha1.AdminServerSpec{Enabled: new(false)},
				Metrics:        v1alpha1.MetricsSpec{Enabled: new(false)},
				MaxClientCnxns: new(int32(0)),
			},
			Scheduling: v1alpha1.SchedulingSpec{PreStopDelaySeconds: new(int64(0))},
			Discovery:  v1alpha1.DiscoverySpec{Enabled: new(false)},
			Storage: v1alpha1.StorageSpec{Data: v1alpha1.StorageVolumeSpec{
				Size:      resource.MustParse("1Gi"),
				Ephemeral: true,
			}},
		},
	}
	if err := r.Create(ctx, zk); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.Delete(cleanupCtx, zk)
	})

	var fetched v1alpha1.ZookeeperCluster
	if err := r.Get(ctx, client.ObjectKeyFromObject(zk), &fetched); err != nil {
		t.Fatal(err)
	}
	if fetched.Spec.Config.AdminServer.Enabled == nil || *fetched.Spec.Config.AdminServer.Enabled {
		t.Fatal("typed client adminServer.enabled did not round-trip as false")
	}
	if fetched.Spec.Config.Metrics.Enabled == nil || *fetched.Spec.Config.Metrics.Enabled {
		t.Fatal("typed client metrics.enabled did not round-trip as false")
	}
	if fetched.Spec.Discovery.Enabled == nil || *fetched.Spec.Discovery.Enabled {
		t.Fatal("typed client discovery.enabled did not round-trip as false")
	}
	if fetched.Spec.Config.MaxClientCnxns == nil || *fetched.Spec.Config.MaxClientCnxns != 0 {
		t.Fatal("typed client maxClientCnxns did not round-trip as 0")
	}

	if delay := fetched.Spec.Scheduling.PreStopDelaySeconds; delay == nil || *delay != 0 {
		t.Fatal("typed client preStopDelaySeconds did not round-trip as 0")
	}

	bad := &v1alpha1.ZookeeperCluster{
		Name: "typed-zero-grace", Namespace: "default",
		Spec: v1alpha1.ZookeeperClusterSpec{
			Replicas:   1,
			Scheduling: v1alpha1.SchedulingSpec{TerminationGracePeriodSeconds: new(int64(0))},
			Storage: v1alpha1.StorageSpec{Data: v1alpha1.StorageVolumeSpec{
				Size:      resource.MustParse("1Gi"),
				Ephemeral: true,
			}},
		},
	}
	err := r.Create(ctx, bad)
	if err == nil {
		_ = r.Delete(ctx, bad)
		t.Fatal("expected the CRD to reject terminationGracePeriodSeconds: 0 from a typed client")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("create error = %v, want Invalid", err)
	}
}

func testTerminationGracePeriodMustBePositive(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "zookeeper.operator.io/v1alpha1",
		"kind":       "ZookeeperCluster",
		"metadata": map[string]any{
			"name":      "zero-grace",
			"namespace": "default",
		},
		"spec": map[string]any{
			"replicas":   int64(1),
			"scheduling": map[string]any{"terminationGracePeriodSeconds": int64(0)},
			"storage": map[string]any{"data": map[string]any{
				"size":      "1Gi",
				"ephemeral": true,
			}},
		},
	}}
	err := r.Create(ctx, obj)
	if err == nil {
		_ = r.Delete(ctx, obj)
		t.Fatal("expected the CRD to reject terminationGracePeriodSeconds: 0")
	}
	if !apierrors.IsInvalid(err) {
		t.Fatalf("create error = %v, want Invalid", err)
	}
}

func testNotReadyEviction(t *testing.T, r *ClusterReconciler) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	zk := testZk(3)
	zk.Name = "pdb-check"
	obs := planObserved(r, zk, 3, 3, 1)
	var victim *corev1.Pod
	for ordinal := range 3 {
		pod := &corev1.Pod{
			Name: fmt.Sprintf("%s-%d", zk.Name, ordinal), Namespace: zk.Namespace, Labels: build.SelectorLabels(zk),
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "zk", Image: "zookeeper:3.9.7"}}},
		}
		if err := r.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		ready := corev1.ConditionFalse
		if ordinal == 0 {
			ready = corev1.ConditionTrue
		}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}}
		if err := r.Status().Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if ordinal == 0 {
			obs.pods[0] = *pod
		} else {
			obs.pods = append(obs.pods, *pod)
			victim = pod
		}
	}
	pdb := buildForAPIServer(t, zk, 3, disruptionFloor(zk, obs, 3)).PodDisruptionBudget
	if err := r.Create(ctx, pdb); err != nil {
		t.Fatal(err)
	}
	evict := func() error {
		t.Helper()
		// envtest has no disruption controller; supply the status it would compute.
		pdb.Status = policyv1.PodDisruptionBudgetStatus{
			ObservedGeneration: pdb.Generation, ExpectedPods: 3, CurrentHealthy: 1,
			DesiredHealthy: pdb.Spec.MinAvailable.IntVal, DisruptionsAllowed: 0,
		}
		if err := r.Status().Update(ctx, pdb); err != nil {
			t.Fatal(err)
		}
		return r.SubResource("eviction").Create(ctx, victim, &policyv1.Eviction{
			Name: victim.Name, Namespace: victim.Namespace,
			DeleteOptions: &metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}},
		})
	}
	if err := evict(); !apierrors.IsTooManyRequests(err) {
		t.Fatalf("generated PDB should block eviction of a running NotReady voter, got %v", err)
	}
	// Control: at equality, the same API admits this eviction even with zero budget.
	minAvailable := intstr.FromInt32(1)
	pdb.Spec.MinAvailable = &minAvailable
	if err := r.Update(ctx, pdb); err != nil {
		t.Fatal(err)
	}
	if err := evict(); err != nil {
		t.Fatalf("control eviction with currentHealthy == desiredHealthy should pass: %v", err)
	}
}

// Change the live PVC between the controller's List and Patch. Let the API
// server enforce the actual resourceVersion precondition.
type concurrentClaimWriter struct {
	client.Client
	changed bool
}

func (w *concurrentClaimWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*corev1.PersistentVolumeClaim); ok && !w.changed {
		var current corev1.PersistentVolumeClaim
		if err := w.Get(ctx, client.ObjectKeyFromObject(obj), &current); err != nil {
			return err
		}
		current.Labels["changed"] = "true"
		if err := w.Update(ctx, &current); err != nil {
			return err
		}
		w.changed = true
	}
	return w.Client.Patch(ctx, obj, patch, opts...)
}

func testExpansionConflict(t *testing.T, r *ClusterReconciler) {
	ctx := t.Context()
	zk := testZk(1)
	zk.Name = "growth"
	zk.Spec.Storage.Data.Size = resource.MustParse("1Gi")
	sc := &storagev1.StorageClass{Name: "grow", Provisioner: "test.example.org", AllowVolumeExpansion: new(true)}
	zk.Spec.Storage.Data.StorageClassName = &sc.Name
	if err := r.Create(ctx, sc); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcile(ctx, zk); err != nil {
		t.Fatal(err)
	}
	claim := ownedClaim("data-growth-0", zk.Namespace, map[string]string{build.ClusterUIDLabel: string(zk.UID)})
	claim.Spec.StorageClassName = &sc.Name
	claim.Spec.VolumeName = "test-pv"
	claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	claim.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	if err := r.Create(ctx, claim); err != nil {
		t.Fatal(err)
	}
	claim.Status.Phase = corev1.ClaimBound
	claim.Status.Capacity = claim.Spec.Resources.Requests.DeepCopy()
	if err := r.Status().Update(ctx, claim); err != nil {
		t.Fatal(err)
	}
	// Grow the CR only after the API server has stored the immutable 1Gi template.
	if err := r.Get(ctx, client.ObjectKeyFromObject(zk), zk); err != nil {
		t.Fatal(err)
	}
	zk.Spec.Storage.Data.Size = resource.MustParse("2Gi")
	if err := r.Update(ctx, zk); err != nil {
		t.Fatal(err)
	}
	writer := &concurrentClaimWriter{Client: r.Client}
	controller := &ClusterReconciler{Client: writer, Scheme: r.Scheme, ClusterDomain: r.ClusterDomain}
	result, err := controller.reconcile(ctx, zk)
	if err != nil || !writer.changed || result.RequeueAfter != requeueFast {
		t.Fatalf("changed=%t result=%v err=%v", writer.changed, result, err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(zk), zk); err != nil {
		t.Fatal(err)
	}
	c := meta.FindStatusCondition(zk.Status.Conditions, ConditionStorageReady)
	if c == nil || c.Reason != "ExpansionConflict" || zk.Status.Operation.Phase == v1alpha1.OperationPhaseFailed || meta.IsStatusConditionTrue(zk.Status.Conditions, ConditionDegraded) {
		t.Fatalf("unexpected status: %+v", zk.Status)
	}
	if _, err := controller.reconcile(ctx, zk); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(claim), claim); err != nil {
		t.Fatal(err)
	}
	if claim.Spec.Resources.Requests.Storage().String() != "2Gi" || claim.Labels["changed"] != "true" {
		t.Fatal(claim)
	}
	var sts appsv1.StatefulSet
	if err := r.Get(ctx, client.ObjectKeyFromObject(zk), &sts); err != nil {
		t.Fatal(err)
	}
	templates := sts.Spec.VolumeClaimTemplates
	if len(templates) != 1 || templates[0].Spec.Resources.Requests.Storage().String() != "1Gi" {
		t.Fatalf("expansion changed the StatefulSet claim template: %v", templates)
	}

	t.Run("deletion between preflight and reconciliation", func(t *testing.T) {
		if err := r.Get(ctx, client.ObjectKeyFromObject(zk), zk); err != nil {
			t.Fatal(err)
		}
		next := zk.DeepCopy()
		next.Spec.Storage.Data.Size = resource.MustParse("3Gi")
		validator := webhook.ZookeeperClusterValidator{Reader: r.Client, Client: r.Client}
		if _, err := validator.ValidateUpdate(ctx, zk, next); err != nil {
			t.Fatal(err)
		}
		if err := r.Update(ctx, next); err != nil {
			t.Fatal(err)
		}
		claim.Finalizers = append(claim.Finalizers, "test.example.org/hold")
		if err := r.Update(ctx, claim); err != nil {
			t.Fatal(err)
		}
		if err := r.Delete(ctx, claim); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcile(ctx, next); err == nil || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("expected deletion to block expansion, got %v", err)
		}
		if err := r.Get(ctx, client.ObjectKeyFromObject(next), next); err != nil {
			t.Fatal(err)
		}
		condition := meta.FindStatusCondition(next.Status.Conditions, ConditionStorageReady)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "ExpansionFailed" || condition.ObservedGeneration != next.Generation {
			t.Fatalf("unexpected storage condition: %v", condition)
		}
		if err := r.Get(ctx, client.ObjectKeyFromObject(claim), claim); err != nil {
			t.Fatal(err)
		}
		if claim.Spec.Resources.Requests.Storage().String() != "2Gi" {
			t.Fatal("terminating claim was expanded")
		}
		larger := next.DeepCopy()
		larger.Spec.Storage.Data.Size = resource.MustParse("4Gi")
		if _, err := validator.ValidateUpdate(ctx, next, larger); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("expected preflight to reject terminating claim, got %v", err)
		}
	})
}
