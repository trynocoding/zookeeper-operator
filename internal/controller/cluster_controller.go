// Package controller implements the ZookeeperCluster reconciliation loop.
//
// The loop is deliberately a small state machine: observe the cluster, render desired
// resources with pure builders, apply them with server-side apply, then execute at most
// one unsafe action (membership change, scale step or pod restart) that is guarded by the
// quorum invariant.
package controller

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

const (
	requeueFast     = 2 * time.Second
	requeueNormal   = 10 * time.Second
	requeueProgress = 5 * time.Second

	superUserNameKey = "username"
	superUserPassKey = "password"
	defaultUserName  = "super"
)

// ClusterReconciler reconciles a ZookeeperCluster.
type ClusterReconciler struct {
	client.Client
	Scheme        *runtime.Scheme
	Recorder      record.EventRecorder
	ClusterDomain string

	// NewEnsembleClient is injectable for tests.
	NewEnsembleClient func(ctx context.Context, endpoints []string, superUser string, adminPort int32) (ensemble.Client, error)
}

// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=core,resources=services;configmaps;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete

// Reconcile implements the controller-runtime Reconciler interface.
func (r *ClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var zk v1alpha1.ZookeeperCluster
	if err := r.Get(ctx, req.NamespacedName, &zk); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !zk.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &zk)
	}

	if !controllerutil.ContainsFinalizer(&zk, build.Finalizer) {
		controllerutil.AddFinalizer(&zk, build.Finalizer)
		if err := r.Update(ctx, &zk); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	if zk.Spec.Operation.Paused {
		logger.Info("reconciliation paused")
		return r.updateStatusOnly(ctx, &zk, "ReconciliationPaused")
	}

	return r.reconcile(ctx, &zk)
}

type actionKind string

const (
	actionNone         actionKind = "None"
	actionBootstrap    actionKind = "Bootstrap"
	actionAddMember    actionKind = "AddMember"
	actionRemoveMember actionKind = "RemoveMember"
	actionRollout      actionKind = "Rollout"
)

type plannedAction struct {
	kind        actionKind
	member      ensemble.Member
	removeID    int32
	stsReplicas int32
}

func (r *ClusterReconciler) reconcile(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	user, pass, err := r.ensureSuperUser(ctx, zk)
	if err != nil {
		return ctrl.Result{}, err
	}
	digest := ensemble.SuperUserDigest(user, pass)
	auth := ensemble.SuperUserAuth(user, pass)

	obs, err := r.observe(ctx, zk, auth)
	if err != nil {
		return ctrl.Result{}, err
	}
	if obs.client != nil {
		defer obs.client.Close()
	}

	plan := r.plan(zk, obs)

	seed, err := r.seed(zk, obs)
	if err != nil {
		return ctrl.Result{}, err
	}

	res, err := build.Build(build.BuildInput{
		Cluster:         zk,
		Seed:            seed,
		ClusterDomain:   r.ClusterDomain,
		SuperUserDigest: digest,
		Replicas:        plan.stsReplicas,
	})
	if err != nil {
		r.Recorder.Event(zk, corev1.EventTypeWarning, "InvalidConfiguration", err.Error())
		return r.fail(ctx, zk, obs, fmt.Errorf("building resources: %w", err))
	}

	if err := r.apply(ctx, zk, res); err != nil {
		return ctrl.Result{}, err
	}

	if plan.kind == actionNone && obs.config != nil && needsRollout(obs, res.StatefulSet) {
		plan.kind = actionRollout
	}

	op := currentOperation(zk)
	result := ctrl.Result{}

	switch plan.kind {
	case actionBootstrap:
		op = startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhaseScaling, "waiting for the ensemble to bootstrap")
		result.RequeueAfter = requeueProgress

	case actionAddMember:
		if obs.client == nil {
			return r.fail(ctx, zk, obs, fmt.Errorf("cannot add member: ensemble is unreachable"))
		}
		op = startOperation(op, v1alpha1.OperationTypeScaleUp, v1alpha1.OperationPhaseReconfiguring,
			fmt.Sprintf("adding member %d (%s)", plan.member.ID, plan.member.Host))
		logger.Info("adding ZooKeeper member", "id", plan.member.ID, "host", plan.member.Host)
		if err := obs.client.AddMember(ctx, plan.member, obs.config.Version); err != nil {
			r.Recorder.Eventf(zk, corev1.EventTypeWarning, "ReconfigFailed", "add member %d: %v", plan.member.ID, err)
			return r.failWithStatus(ctx, zk, obs, res, op, fmt.Errorf("adding member %d: %w", plan.member.ID, err))
		}
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "MemberAdded", "added ZooKeeper member %d", plan.member.ID)
		// Re-read the config so the status reflects the new version immediately.
		if cfg, err := obs.client.Config(ctx); err == nil {
			obs.config = cfg
		}
		op.Message = fmt.Sprintf("member %d added; scaling StatefulSet", plan.member.ID)
		result.RequeueAfter = requeueFast

	case actionRemoveMember:
		if obs.client == nil {
			return r.fail(ctx, zk, obs, fmt.Errorf("cannot remove member: ensemble is unreachable"))
		}
		op = startOperation(op, v1alpha1.OperationTypeScaleDown, v1alpha1.OperationPhaseReconfiguring,
			fmt.Sprintf("removing member %d", plan.removeID))
		logger.Info("removing ZooKeeper member", "id", plan.removeID)
		if err := obs.client.RemoveMember(ctx, plan.removeID, obs.config.Version); err != nil {
			r.Recorder.Eventf(zk, corev1.EventTypeWarning, "ReconfigFailed", "remove member %d: %v", plan.removeID, err)
			return r.failWithStatus(ctx, zk, obs, res, op, fmt.Errorf("removing member %d: %w", plan.removeID, err))
		}
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "MemberRemoved", "removed ZooKeeper member %d", plan.removeID)
		if cfg, err := obs.client.Config(ctx); err == nil {
			obs.config = cfg
		}
		op.Message = fmt.Sprintf("member %d removed; scaling StatefulSet", plan.removeID)
		result.RequeueAfter = requeueFast

	case actionRollout:
		victim, err := r.chooseRolloutVictim(obs, res.StatefulSet)
		if err != nil {
			// Not an error: wait for the ensemble to be healthy enough to roll.
			op = startOperation(op, v1alpha1.OperationTypeUpgrade, v1alpha1.OperationPhaseRolling, err.Error())
			result.RequeueAfter = requeueNormal
			break
		}
		if victim == nil {
			op = completedOperation(op, "all pods are at the desired revision")
			result.RequeueAfter = requeueNormal
			break
		}
		total, updated := rolloutProgress(obs, res.StatefulSet)
		op = startOperation(op, v1alpha1.OperationTypeUpgrade, v1alpha1.OperationPhaseRolling,
			fmt.Sprintf("restarting pod %s", victim.Name))
		op.Progress = build.FormatProgress(updated, total)
		if zk.Spec.Upgrade.Strategy == v1alpha1.UpgradeStrategyManual && !upgradeApproved(zk, planHash(res)) {
			op.Phase = v1alpha1.OperationPhaseWaitingForApproval
			op.PlanHash = planHash(res)
			op.Message = "manual upgrade waiting for annotation " + build.ApproveUpgradeAnnotation + "=" + op.PlanHash
			result.RequeueAfter = requeueNormal
			break
		}
		logger.Info("restarting ZooKeeper pod", "pod", victim.Name, "role", roleOf(obs, victim.Name))
		if err := r.Delete(ctx, victim, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
			return r.failWithStatus(ctx, zk, obs, res, op, fmt.Errorf("deleting pod %s: %w", victim.Name, err))
		}
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "PodRestarted", "restarted ZooKeeper pod %s", victim.Name)
		result.RequeueAfter = requeueProgress

	default:
		wasActive := operationActive(op)
		if zk.Spec.Operation.Stopped && obs.sts != nil && obs.sts.Spec.Replicas != nil && *obs.sts.Spec.Replicas != 0 {
			op = startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhaseScaling, "scaling down to zero")
			result.RequeueAfter = requeueProgress
		} else if zk.Spec.Operation.Stopped {
			op = settleOperation(op)
			if wasActive {
				op.Message = "cluster is stopped"
			}
		} else if obs.config == nil && obs.sts != nil {
			op = startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhaseScaling, "waiting for a trustworthy ensemble configuration")
			result.RequeueAfter = requeueNormal
		} else {
			if wasActive {
				if op.Type == v1alpha1.OperationTypeUpgrade && res != nil {
					if total, _ := rolloutProgress(obs, res.StatefulSet); total > 0 {
						op.Progress = build.FormatProgress(total, total)
					}
				}
				op.Message = "cluster is stable"
			}
			op = settleOperation(op)
			if wasActive && op.Phase == v1alpha1.OperationPhaseCompleted {
				r.Recorder.Event(zk, corev1.EventTypeNormal, "OperationCompleted", op.Message)
			}
			if !available(obs, zk) {
				result.RequeueAfter = requeueNormal
			}
		}
	}

	if err := r.updateStatus(ctx, zk, obs, res, op); err != nil {
		return ctrl.Result{}, err
	}
	return result, nil
}

// plan decides the next unsafe action and the StatefulSet replica count. It is a pure
// function of the CR and the observed cluster.
func (r *ClusterReconciler) plan(zk *v1alpha1.ZookeeperCluster, obs *observed) plannedAction {
	current := int32(0)
	if obs.sts != nil && obs.sts.Spec.Replicas != nil {
		current = *obs.sts.Spec.Replicas
	}
	spec := zk.Spec.Replicas

	if zk.Spec.Operation.Stopped {
		return plannedAction{kind: actionNone, stsReplicas: 0}
	}
	if obs.sts == nil || current == 0 {
		return plannedAction{kind: actionBootstrap, stsReplicas: spec}
	}
	if obs.config == nil {
		// Bootstrap in progress, or the ensemble is unreachable. Never change membership or
		// replicas without a trustworthy view; that is how split configs happen.
		return plannedAction{kind: actionNone, stsReplicas: current}
	}

	memberCount := int32(len(obs.config.Members))

	// Finish an in-flight scale step before starting another.
	if memberCount < current {
		return plannedAction{kind: actionNone, stsReplicas: memberCount}
	}
	if memberCount > current {
		return plannedAction{kind: actionNone, stsReplicas: memberCount}
	}

	if memberCount < spec {
		id := nextMemberID(obs.config, spec)
		return plannedAction{
			kind:        actionAddMember,
			member:      member(id, zk, r.ClusterDomain),
			stsReplicas: current,
		}
	}
	if memberCount > spec {
		return plannedAction{
			kind:        actionRemoveMember,
			removeID:    removableMemberID(obs.config, spec),
			stsReplicas: current,
		}
	}
	return plannedAction{kind: actionNone, stsReplicas: spec}
}

func (r *ClusterReconciler) apply(ctx context.Context, zk *v1alpha1.ZookeeperCluster, res *build.Resources) error {
	objects := []client.Object{
		res.ConfigMap,
		res.HeadlessService,
		res.ClientService,
		res.AdminService,
		res.MetricsService,
		res.PodDisruptionBudget,
		res.Discovery,
		res.StatefulSet,
	}
	for _, obj := range objects {
		if obj == nil {
			continue
		}
		if err := controllerutil.SetControllerReference(zk, obj, r.Scheme); err != nil {
			return err
		}
		gvk, err := apiutil.GVKForObject(obj, r.Scheme)
		if err != nil {
			return err
		}
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		if err := r.Patch(ctx, obj, client.Apply,
			client.FieldOwner(build.FieldManager),
			client.ForceOwnership,
		); err != nil {
			return fmt.Errorf("applying %T %s: %w", obj, obj.GetName(), err)
		}
	}
	if res.Discovery == nil {
		if err := r.deleteDiscoveryIfOwned(ctx, zk); err != nil {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) deleteDiscoveryIfOwned(ctx context.Context, zk *v1alpha1.ZookeeperCluster) error {
	var cm corev1.ConfigMap
	err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.DiscoveryConfigMapName(zk)}, &cm)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&cm, zk) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, &cm))
}

func (r *ClusterReconciler) ensureSuperUser(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (string, string, error) {
	var secret corev1.Secret
	key := client.ObjectKey{Namespace: zk.Namespace, Name: build.SuperUserSecretName(zk)}
	err := r.Get(ctx, key, &secret)
	if err == nil {
		user := string(secret.Data[superUserNameKey])
		pass := string(secret.Data[superUserPassKey])
		if user == "" || pass == "" {
			return "", "", fmt.Errorf("secret %s must contain %q and %q", key.Name, superUserNameKey, superUserPassKey)
		}
		return user, pass, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", "", err
	}

	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return "", "", err
	}
	pass := base64.RawURLEncoding.EncodeToString(raw)
	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			Labels:    build.CommonLabels(zk),
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			superUserNameKey: []byte(defaultUserName),
			superUserPassKey: []byte(pass),
		},
	}
	if err := controllerutil.SetControllerReference(zk, &secret, r.Scheme); err != nil {
		return "", "", err
	}
	if err := r.Create(ctx, &secret); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return r.ensureSuperUser(ctx, zk)
		}
		return "", "", err
	}
	return defaultUserName, pass, nil
}

func (r *ClusterReconciler) seed(zk *v1alpha1.ZookeeperCluster, obs *observed) ([]ensemble.Member, error) {
	if obs.config != nil {
		return build.SeedFromConfig(obs.config), nil
	}
	// No ensemble yet. Seed with the pods that exist, or with the full spec on first create.
	if obs.sts == nil {
		return build.SeedMembers(zk, r.ClusterDomain), nil
	}
	current := int32(0)
	if obs.sts.Spec.Replicas != nil {
		current = *obs.sts.Spec.Replicas
	}
	if current == 0 {
		return build.SeedMembers(zk, r.ClusterDomain), nil
	}
	members := make([]ensemble.Member, 0, current)
	for ordinal := int32(0); ordinal < current; ordinal++ {
		members = append(members, member(ordinal+1, zk, r.ClusterDomain))
	}
	return members, nil
}

func member(id int32, zk *v1alpha1.ZookeeperCluster, clusterDomain string) ensemble.Member {
	return ensemble.Member{
		ID:           id,
		Host:         build.RenderPodNameFQDN(zk.Name, zk.Namespace, clusterDomain, id-1),
		Role:         "participant",
		QuorumPort:   v1alpha1.DefaultQuorumPort,
		ElectionPort: v1alpha1.DefaultElectionPort,
		ClientPort:   v1alpha1.DefaultClientPort,
	}
}

func nextMemberID(cfg *ensemble.Config, target int32) int32 {
	present := make(map[int32]struct{}, len(cfg.Members))
	for _, m := range cfg.Members {
		present[m.ID] = struct{}{}
	}
	for id := int32(1); id <= target; id++ {
		if _, ok := present[id]; !ok {
			return id
		}
	}
	// Should not happen when len(members) < target, but stay deterministic.
	return target
}

func removableMemberID(cfg *ensemble.Config, target int32) int32 {
	var highest int32
	for _, m := range cfg.Members {
		if m.ID > target && m.ID > highest {
			highest = m.ID
		}
	}
	if highest != 0 {
		return highest
	}
	// All ids are within the target range but there are too many (e.g. duplicates).
	for _, m := range cfg.Members {
		if m.ID > highest {
			highest = m.ID
		}
	}
	return highest
}

func (r *ClusterReconciler) observe(ctx context.Context, zk *v1alpha1.ZookeeperCluster, auth string) (*observed, error) {
	obs := &observed{}
	var sts appsv1.StatefulSet
	err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &sts)
	if err == nil {
		obs.sts = &sts
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}

	pods, err := r.pods(ctx, zk)
	if err != nil {
		return nil, err
	}
	obs.pods = pods

	endpoints := r.endpoints(pods)
	if len(endpoints) == 0 {
		return obs, nil
	}
	adminPort := zk.Spec.Config.AdminServer.Port
	if !zk.Spec.Config.AdminServer.Enabled {
		adminPort = 0
	}
	clientImpl, err := r.dial(ctx, endpoints, auth, adminPort)
	if err != nil {
		log.FromContext(ctx).Info("ensemble dial failed", "error", err.Error())
		obs.ensembleErr = err
		return obs, nil
	}
	obs.client = clientImpl
	cfg, err := clientImpl.Config(ctx)
	if err != nil {
		log.FromContext(ctx).Info("reading /zookeeper/config failed", "error", err.Error())
		obs.ensembleErr = err
	} else {
		obs.config = cfg
	}
	statuses, err := clientImpl.Status(ctx, podRefs(pods))
	if err != nil {
		log.FromContext(ctx).Info("reading member status failed", "error", err.Error())
	} else {
		obs.members = statuses
	}
	return obs, nil
}

func (r *ClusterReconciler) dial(ctx context.Context, endpoints []string, auth string, adminPort int32) (ensemble.Client, error) {
	if r.NewEnsembleClient != nil {
		return r.NewEnsembleClient(ctx, endpoints, auth, adminPort)
	}
	return ensemble.Dial(ctx, endpoints, auth, adminPort)
}

func (r *ClusterReconciler) pods(ctx context.Context, zk *v1alpha1.ZookeeperCluster) ([]corev1.Pod, error) {
	var list corev1.PodList
	selector := labels.SelectorFromSet(build.SelectorLabels(zk))
	if err := r.List(ctx, &list, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, err
	}
	pods := list.Items
	sortPods(pods)
	return pods, nil
}

func (r *ClusterReconciler) endpoints(pods []corev1.Pod) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(endpoint string) {
		if endpoint == "" {
			return
		}
		if _, ok := seen[endpoint]; ok {
			return
		}
		seen[endpoint] = struct{}{}
		out = append(out, endpoint)
	}

	// Only dial pods that actually exist and have an IP. Feeding go-zookeeper a DNS
	// name for a pod that the StatefulSet has not created yet makes the whole connect
	// attempt fail, which is exactly the window a scale-up operates in.
	for _, pod := range pods {
		if pod.Status.PodIP != "" {
			add(fmt.Sprintf("%s:%d", pod.Status.PodIP, v1alpha1.DefaultClientPort))
		}
	}
	return out
}

func (r *ClusterReconciler) updateStatusOnly(ctx context.Context, zk *v1alpha1.ZookeeperCluster, reason string) (ctrl.Result, error) {
	old := zk.DeepCopy()
	conditions := append([]metav1.Condition(nil), zk.Status.Conditions...)
	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               ConditionProgressing,
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            "reconciliation is paused by spec.operation.paused",
		ObservedGeneration: zk.Generation,
	})
	zk.Status.Conditions = conditions
	return ctrl.Result{}, r.Status().Patch(ctx, zk, client.MergeFrom(old))
}

func currentOperation(zk *v1alpha1.ZookeeperCluster) v1alpha1.OperationStatus {
	return zk.Status.Operation
}

func startOperation(op v1alpha1.OperationStatus, typ v1alpha1.OperationType, phase v1alpha1.OperationPhase, message string) v1alpha1.OperationStatus {
	now := metav1.Now()
	if op.Type != typ || op.Phase == v1alpha1.OperationPhaseCompleted || op.Phase == v1alpha1.OperationPhaseFailed || op.Phase == v1alpha1.OperationPhaseNone {
		op.StartedAt = &now
		op.CompletedAt = nil
	}
	op.Type = typ
	op.Phase = phase
	op.Message = message
	return op
}

func completedOperation(op v1alpha1.OperationStatus, message string) v1alpha1.OperationStatus {
	if op.Phase == v1alpha1.OperationPhaseCompleted && op.Message == message {
		return op
	}
	now := metav1.Now()
	op.Phase = v1alpha1.OperationPhaseCompleted
	op.Message = message
	op.CompletedAt = &now
	return op
}

func settleOperation(op v1alpha1.OperationStatus) v1alpha1.OperationStatus {
	switch op.Phase {
	case v1alpha1.OperationPhaseNone, v1alpha1.OperationPhaseCompleted, v1alpha1.OperationPhaseFailed, "":
		return op
	default:
		now := metav1.Now()
		op.Phase = v1alpha1.OperationPhaseCompleted
		op.CompletedAt = &now
		if op.Message == "" {
			op.Message = "operation completed"
		}
		return op
	}
}

func upgradeApproved(zk *v1alpha1.ZookeeperCluster, hash string) bool {
	return zk.Annotations[build.ApproveUpgradeAnnotation] == hash
}

// SetupWithManager registers the controller and its watches.
func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ZookeeperCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.mapPod),
			builder.WithPredicates(podPredicate())).
		Named("zookeepercluster").
		Complete(r)
}

func (r *ClusterReconciler) mapPod(_ context.Context, obj client.Object) []ctrl.Request {
	name := obj.GetLabels()["app.kubernetes.io/instance"]
	if name == "" {
		return nil
	}
	return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: name}}}
}

func podPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, okOld := e.ObjectOld.(*corev1.Pod)
			newPod, okNew := e.ObjectNew.(*corev1.Pod)
			if !okOld || !okNew {
				return true
			}
			if oldPod.Status.Phase != newPod.Status.Phase {
				return true
			}
			if isPodReady(oldPod) != isPodReady(newPod) {
				return true
			}
			if oldPod.Annotations[build.RevisionAnnotation] != newPod.Annotations[build.RevisionAnnotation] {
				return true
			}
			return false
		},
	}
}
