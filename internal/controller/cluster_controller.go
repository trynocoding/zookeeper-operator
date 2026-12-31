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
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	controlleroptions "sigs.k8s.io/controller-runtime/pkg/controller"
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
	requeueStable   = 30 * time.Second

	superUserNameKey = "username"
	superUserPassKey = "password"
	defaultUserName  = build.JAASAdminUser
)

type operatorCredential struct {
	username, password string
}

// Store only a verifier for the operator's random 192-bit credential, not for
// any human-chosen business password. Backups can be restored under a new UID.
func (c operatorCredential) hash() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(c.username+"\x00"+c.password)))
}

// ClusterReconciler reconciles a ZookeeperCluster.
type ClusterReconciler struct {
	client.Client
	APIReader     client.Reader
	Scheme        *runtime.Scheme
	Recorder      record.EventRecorder
	ClusterDomain string

	MaxConcurrentReconciles int
	newEnsembleClient       func(context.Context, []string, operatorCredential, bool, int32, *tls.Config) (ensemble.Client, error)
}

// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=zookeeper.operator.io,resources=zookeeperclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=core,resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=core,resources=services;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete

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

	if added, err := r.ensureFinalizer(ctx, &zk); err != nil {
		return ctrl.Result{}, err
	} else if added {
		return ctrl.Result{RequeueAfter: requeueFast}, nil
	}

	if zk.Spec.Operation.Paused {
		logger.Info("reconciliation paused")
		return r.updateStatusOnly(ctx, &zk, "ReconciliationPaused")
	}

	return r.reconcile(ctx, &zk)
}

// ensureFinalizer patches only the metadata. A full Update round-trips the typed
// spec through JSON, where omitempty drops explicit false/zero values and the
// API server applies the CRD defaults again.
func (r *ClusterReconciler) ensureFinalizer(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (bool, error) {
	if controllerutil.ContainsFinalizer(zk, build.Finalizer) {
		return false, nil
	}
	old := zk.DeepCopy()
	controllerutil.AddFinalizer(zk, build.Finalizer)
	// A merge patch replaces the whole finalizer list. Retry on concurrent edits.
	if err := r.Patch(ctx, zk, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, err
	}
	return true, nil
}

type actionKind string

const (
	actionNone          actionKind = "None"
	actionBootstrap     actionKind = "Bootstrap"
	actionWait          actionKind = "Wait"
	actionResize        actionKind = "Resize"
	actionShrink        actionKind = "Shrink"
	actionSaveJoin      actionKind = "SaveJoin"
	actionClearJoin     actionKind = "ClearJoin"
	actionSaveRecovery  actionKind = "SaveRecovery"
	actionClearRecovery actionKind = "ClearRecovery"
	actionAddMember     actionKind = "AddMember"
	actionRemoveMember  actionKind = "RemoveMember"
	actionRollout       actionKind = "Rollout"
)

type plannedAction struct {
	kind        actionKind
	message     string
	member      ensemble.Member
	removeID    int32
	stsReplicas int32
}

func (r *ClusterReconciler) reconcile(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (ctrl.Result, error) {
	credential, err := r.ensureSuperUser(ctx, zk)
	if err != nil {
		return r.failBeforeObservation(ctx, zk, err)
	}

	obs, err := r.observe(ctx, zk, credential)
	if err != nil {
		return r.failBeforeObservation(ctx, zk, err)
	}
	if obs.client != nil {
		defer obs.client.Close()
	}

	if obs.config != nil {
		syncedVoters.Observe(float64(readyVoting(obs)))
	}
	plan := r.plan(zk, obs)
	if !zk.Spec.Operation.Stopped &&
		(obs.sts == nil || statefulReplicas(obs.sts) == 0 || zk.Status.RecoveryReplicas != 0) {
		if err := r.checkBootstrapPVCs(ctx, zk); err != nil {
			floor := disruptionFloor(zk, obs, plan.stsReplicas)
			return r.failWithProtection(ctx, zk, obs, floor, err)
		}
	}
	deferredMembership := false
	// Do not start a membership change while a rollout is still in progress;
	// let the rollout finish and process the new target on a later reconcile.
	// A scale-up that would add quorum headroom is allowed to break a rollout
	// that cannot make progress (for example a single-node upgrade).
	if isMembershipAction(plan.kind) && upgradeOperationActive(zk.Status.Operation) &&
		!r.shouldPrioritizeMembership(zk, obs, plan) {
		plan.kind = actionNone
		plan.stsReplicas = statefulReplicas(obs.sts)
		deferredMembership = true
	}
	if obs.sts == nil && zk.Spec.Operation.Stopped {
		op := completedOperation(currentOperation(zk), "cluster is stopped")
		return ctrl.Result{}, r.updateStatus(ctx, zk, obs, nil, op)
	}

	switch plan.kind {
	case actionSaveJoin:
		return r.checkpoint(ctx, zk, func(s *v1alpha1.ZookeeperClusterStatus) {
			s.PendingJoin = plan.stsReplicas + 1
		})
	case actionClearJoin:
		return r.checkpoint(ctx, zk, func(s *v1alpha1.ZookeeperClusterStatus) { s.PendingJoin = 0 })
	case actionSaveRecovery:
		return r.checkpoint(ctx, zk, func(s *v1alpha1.ZookeeperClusterStatus) {
			s.RecoveryReplicas = plan.stsReplicas
			s.RecoveryVersion = strconv.FormatInt(obs.config.Version, 16)
		})
	case actionClearRecovery:
		return r.checkpoint(ctx, zk, func(s *v1alpha1.ZookeeperClusterStatus) {
			s.RecoveryReplicas, s.RecoveryVersion = 0, ""
		})
	}

	return r.prepareResources(ctx, zk, obs, plan, deferredMembership, credential)
}

// failBeforeObservation records a failure that happened before a reliable
// observation of the ensemble. The last observed status must stay visible so
// an operator credential or API error does not look like an empty cluster.
// Raise the disruption floor first so the failure itself cannot make voters
// evictable while the Operator cannot verify quorum.
func (r *ClusterReconciler) failBeforeObservation(ctx context.Context, zk *v1alpha1.ZookeeperCluster, err error) (ctrl.Result, error) {
	obs, protectErr := r.observedForProtection(ctx, zk)
	if protectErr != nil {
		err = errors.Join(err, protectErr)
	}
	if obs.sts != nil && statefulReplicas(obs.sts) > 0 {
		floor := disruptionFloor(zk, obs, zk.Spec.Replicas)
		if budgetErr := r.tightenDisruptionBudget(ctx, zk, floor); budgetErr != nil {
			err = errors.Join(err, budgetErr)
		}
	}
	op := failedOperation(currentOperation(zk), err)
	if statusErr := r.updateFailureStatus(ctx, zk, op, err); statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	return ctrl.Result{}, err
}

// observedForProtection collects only the Kubernetes state needed to compute a
// conservative disruption floor. It deliberately does not dial ZooKeeper: the
// caller is already handling a failure that prevented normal observation.
func (r *ClusterReconciler) observedForProtection(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (*observed, error) {
	obs := &observed{}
	var sts appsv1.StatefulSet
	if err := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &sts); err != nil {
		if apierrors.IsNotFound(err) {
			return obs, nil
		}
		return obs, fmt.Errorf("reading StatefulSet for disruption protection: %w", err)
	}
	if !ownedObject(&sts, zk) {
		return obs, nil
	}
	obs.sts = &sts
	pods, unownedPods, err := r.pods(ctx, zk, &sts)
	if err != nil {
		return obs, fmt.Errorf("listing Pods for disruption protection: %w", err)
	}
	obs.pods, obs.unownedPods = pods, unownedPods
	return obs, nil
}

// protectFailure raises the disruption floor before recording a failure so an
// error path cannot make serving voters more evictable. It is a no-op when no
// running StatefulSet exists.
func (r *ClusterReconciler) protectFailure(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, floor int32, err error) error {
	if obs != nil && obs.sts != nil && statefulReplicas(obs.sts) > 0 {
		if budgetErr := r.tightenDisruptionBudget(ctx, zk, floor); budgetErr != nil {
			err = errors.Join(err, budgetErr)
		}
	}
	return err
}

// failWithProtection raises the disruption floor before recording a failure.
func (r *ClusterReconciler) failWithProtection(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, floor int32, err error) (ctrl.Result, error) {
	return r.fail(ctx, zk, obs, r.protectFailure(ctx, zk, obs, floor, err))
}

func (r *ClusterReconciler) failWithStatusProtection(
	ctx context.Context,
	zk *v1alpha1.ZookeeperCluster,
	obs *observed,
	res *build.Resources,
	op v1alpha1.OperationStatus,
	floor int32,
	err error,
) (ctrl.Result, error) {
	return r.failWithStatus(ctx, zk, obs, res, op, r.protectFailure(ctx, zk, obs, floor, err))
}

func (r *ClusterReconciler) prepareResources(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, plan plannedAction, deferredMembership bool, credential operatorCredential) (ctrl.Result, error) {
	seed, err := r.seed(zk, obs)
	if err != nil {
		return ctrl.Result{}, err
	}

	floorDesired := zk.Spec.Replicas
	if deferredMembership {
		// The membership change is deferred; keep the disruption budget at the
		// stable floor so an in-flight rollout can still evict pods.
		floorDesired = statefulReplicas(obs.sts)
	}
	floor := disruptionFloor(zk, obs, floorDesired)
	// A joining Pod can become Ready before it votes or we reconcile again.
	// Reserve its slot in the budget before increasing the StatefulSet target.
	if plan.kind == actionResize && plan.stsReplicas > statefulReplicas(obs.sts) {
		floor = max(floor, plan.stsReplicas+obs.unownedPods)
	}
	jaasSecret, err := r.ensureServerJAAS(ctx, zk, credential)
	if err != nil {
		return r.failWithProtection(ctx, zk, obs, floor, err)
	}
	res, err := build.Build(build.BuildInput{
		Cluster:         zk,
		Seed:            seed,
		ClusterDomain:   r.ClusterDomain,
		SuperUserDigest: ensemble.SuperUserDigest(credential.username, credential.password),
		JAASSecretName:  jaasSecret,
		JAASAdminHash:   credential.hash(),
		ClientTLSCAHash: obs.clientTLSCAHash,
		ExternalClient:  obs.externalClient,
		Replicas:        plan.stsReplicas,
		DisruptionFloor: floor,
	})
	if err != nil {
		r.Recorder.Event(zk, corev1.EventTypeWarning, "InvalidConfiguration", err.Error())
		return r.failWithProtection(ctx, zk, obs, floor, fmt.Errorf("building resources: %w", err))
	}

	if joinSeed := r.joinSeed(zk, obs); joinSeed != "" {
		res.ConfigMap.Data[build.JoinSeedKey] = joinSeed
		res.ConfigMap.Data[build.JoinIDKey] = strconv.FormatInt(int64(zk.Status.PendingJoin), 10)
		res.ConfigMap.Data[build.JoinVersionKey] = strconv.FormatInt(obs.config.Version, 16)
	}
	desiredRevision := ""
	if res.StatefulSet != nil && res.StatefulSet.Spec.Template.Annotations != nil {
		desiredRevision = res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation]
	}
	rollback := revisionHasServingVoter(obs, desiredRevision)
	if obs.sts != nil && (plan.kind != actionNone || zk.Spec.Operation.Stopped) &&
		!(rollback && !zk.Spec.Operation.Stopped) {
		if err := r.keepRunningRevision(ctx, zk, obs.sts, res, plan.stsReplicas == 0); err != nil {
			return r.failWithProtection(ctx, zk, obs, floor, err)
		}
	}
	publishedRevision := desiredRevision
	if res.StatefulSet != nil && res.StatefulSet.Spec.Template.Annotations != nil {
		publishedRevision = res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation]
	}
	return r.applyPlan(ctx, zk, obs, plan, deferredMembership, res, floor, publishedRevision)
}

func (r *ClusterReconciler) applyPlan(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, plan plannedAction, deferredMembership bool, res *build.Resources, floor int32, publishedRevision string) (ctrl.Result, error) {
	// Manual approval blocks every resource mutation and membership side effect
	// for the new revision, including a Shrink confirmation write.
	if obs.sts != nil && statefulReplicas(obs.sts) > 0 &&
		zk.Spec.Upgrade.Strategy == v1alpha1.UpgradeStrategyManual &&
		obs.sts.Spec.Template.Annotations[build.RevisionAnnotation] != res.StatefulSet.Spec.Template.Annotations[build.RevisionAnnotation] {
		hash := planHash(zk, res)
		if !upgradeApproved(zk, hash) {
			op := startOperation(currentOperation(zk), v1alpha1.OperationTypeUpgrade, v1alpha1.OperationPhaseWaitingForApproval,
				"manual upgrade waiting for annotation "+build.ApproveUpgradeAnnotation+"="+hash)
			op.PlanHash = hash
			return ctrl.Result{RequeueAfter: requeueNormal}, r.updateStatus(ctx, zk, obs, res, op)
		}
	}
	membershipGateDeferred := false
	if obs.sts != nil && statefulReplicas(obs.sts) > 0 && plan.stsReplicas > 0 &&
		(plan.kind == actionResize || plan.kind == actionShrink || plan.kind == actionAddMember || plan.kind == actionRemoveMember) {
		protected, err := r.membershipDisruptionsBlocked(ctx, zk, res.PodDisruptionBudget)
		if err != nil {
			return r.failWithProtection(ctx, zk, obs, floor, err)
		}
		if !protected {
			plan.kind = actionWait
			plan.stsReplicas = statefulReplicas(obs.sts)
			plan.message = "waiting for the disruption budget to block concurrent evictions"
			res.StatefulSet.Spec.Replicas = &plan.stsReplicas
			membershipGateDeferred = true
		}
	}
	if plan.kind == actionShrink {
		if err := obs.client.ConfirmConfig(ctx, obs.config.Version); err != nil {
			if retryableEnsembleError(err) {
				op := startOperation(currentOperation(zk), v1alpha1.OperationTypeScaleDown, v1alpha1.OperationPhaseReconfiguring,
					"waiting for the removed configuration to be confirmed")
				return ctrl.Result{RequeueAfter: requeueFast}, r.updateStatus(ctx, zk, obs, res, op)
			}
			return r.failWithProtection(ctx, zk, obs, floor, fmt.Errorf("waiting for removed member configuration to commit: %w", err))
		}
	}
	if obs.sts != nil && zk.Status.RecoveryReplicas == 0 && !zk.Spec.Operation.Stopped &&
		plan.stsReplicas > statefulReplicas(obs.sts) {
		if err := r.checkScaleUpPVCs(ctx, zk, obs.sts, statefulReplicas(obs.sts), plan.stsReplicas); err != nil {
			return r.failWithProtection(ctx, zk, obs, floor, err)
		}
	}
	if err := r.reconcileStorage(ctx, zk, obs, res.StatefulSet); err != nil {
		budgetErr := r.tightenDisruptionBudget(ctx, zk, floor)
		if apierrors.IsConflict(err) {
			// Re-list and check ownership before retrying any write or scale step.
			obs.storage.Status, obs.storage.Reason = metav1.ConditionUnknown, "ExpansionConflict"
			obs.storage.Message = "PVC changed during expansion; retrying with a fresh observation"
			if budgetErr != nil {
				return r.fail(ctx, zk, obs, budgetErr)
			}
			return ctrl.Result{RequeueAfter: requeueFast}, r.updateStatus(ctx, zk, obs, res, currentOperation(zk))
		}
		obs.storage.Status, obs.storage.Reason, obs.storage.Message = metav1.ConditionFalse, "ExpansionFailed", err.Error()
		return r.fail(ctx, zk, obs, errors.Join(err, budgetErr))
	}
	if err := r.apply(ctx, zk, res); err != nil {
		return r.failWithProtection(ctx, zk, obs, floor, err)
	}

	// A failed revision can leave a pod that will never sync. Once a known-good
	// template has been published, restart that pod instead of waiting forever.
	if !membershipGateDeferred && r.canForceRollout(zk, obs, plan, publishedRevision) {
		plan.kind = actionRollout
	}

	if plan.kind == actionNone && !zk.Spec.Operation.Stopped && obs.sts != nil &&
		obs.config != nil && statefulReplicas(obs.sts) == plan.stsReplicas &&
		int32(len(obs.config.Members)) == statefulReplicas(obs.sts) &&
		!membershipOperationActive(zk.Status.Operation) &&
		needsRollout(obs, res.StatefulSet) {
		plan.kind = actionRollout
	}

	return r.executePlan(ctx, zk, obs, plan, deferredMembership, res)
}

func (r *ClusterReconciler) executePlan(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, plan plannedAction, deferredMembership bool, res *build.Resources) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	planCount.WithLabelValues(string(plan.kind)).Inc()
	op := currentOperation(zk)
	result := ctrl.Result{}

	switch plan.kind {
	case actionWait:
		op = waitOperation(op, plan.message)
		result.RequeueAfter = requeueNormal
	case actionResize:
		op = resizeOperation(zk, plan, op)
		result.RequeueAfter = requeueFast
	case actionShrink:
		op = startOperation(op, v1alpha1.OperationTypeScaleDown, v1alpha1.OperationPhaseScaling,
			fmt.Sprintf("waiting for StatefulSet to reach %d replicas", plan.stsReplicas))
		result.RequeueAfter = requeueFast
	case actionBootstrap:
		op = startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhaseScaling, "waiting for the ensemble to bootstrap")
		result.RequeueAfter = requeueProgress

	case actionAddMember:
		if obs.client == nil {
			return r.failWithProtection(ctx, zk, obs, disruptionFloor(zk, obs, plan.stsReplicas),
				fmt.Errorf("cannot add member: ensemble is unreachable"))
		}
		op = startOperation(op, v1alpha1.OperationTypeScaleUp, v1alpha1.OperationPhaseReconfiguring,
			fmt.Sprintf("adding member %d (%s)", plan.member.ID, plan.member.Host))
		logger.Info("adding ZooKeeper member", "id", plan.member.ID, "host", plan.member.Host)
		if err := obs.client.AddMember(ctx, plan.member, obs.config.Version); err != nil {
			if retryableEnsembleError(err) {
				op.Message = "configuration changed while adding member; re-observing"
				result.RequeueAfter = requeueFast
				break
			}
			r.Recorder.Eventf(zk, corev1.EventTypeWarning, "ReconfigFailed", "add member %d: %v", plan.member.ID, err)
			return r.failWithStatusProtection(ctx, zk, obs, res, op,
				disruptionFloor(zk, obs, plan.stsReplicas), fmt.Errorf("adding member %d: %w", plan.member.ID, err))
		}
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "MemberAdded", "added ZooKeeper member %d", plan.member.ID)
		// Re-read the config so the status reflects the new version immediately.
		if cfg, err := obs.client.Config(ctx); err == nil {
			obs.config = cfg
		}
		op.Message = fmt.Sprintf("member %d added; waiting for committed membership", plan.member.ID)
		result.RequeueAfter = requeueFast

	case actionRemoveMember:
		if obs.client == nil {
			return r.failWithProtection(ctx, zk, obs, disruptionFloor(zk, obs, plan.stsReplicas),
				fmt.Errorf("cannot remove member: ensemble is unreachable"))
		}
		op = startOperation(op, v1alpha1.OperationTypeScaleDown, v1alpha1.OperationPhaseReconfiguring,
			fmt.Sprintf("removing member %d", plan.removeID))
		logger.Info("removing ZooKeeper member", "id", plan.removeID)
		if err := obs.client.RemoveMember(ctx, plan.removeID, obs.config.Version); err != nil {
			if retryableEnsembleError(err) {
				op.Message = "configuration changed while removing member; re-observing"
				result.RequeueAfter = requeueFast
				break
			}
			r.Recorder.Eventf(zk, corev1.EventTypeWarning, "ReconfigFailed", "remove member %d: %v", plan.removeID, err)
			return r.failWithStatusProtection(ctx, zk, obs, res, op,
				disruptionFloor(zk, obs, plan.stsReplicas), fmt.Errorf("removing member %d: %w", plan.removeID, err))
		}
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "MemberRemoved", "removed ZooKeeper member %d", plan.removeID)
		if cfg, err := obs.client.Config(ctx); err == nil {
			obs.config = cfg
		}
		op.Message = fmt.Sprintf("member %d removed; scaling StatefulSet", plan.removeID)
		result.RequeueAfter = requeueFast

	case actionRollout:
		victim, bypassPDB, err := r.chooseRolloutVictim(zk, obs, res.StatefulSet)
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
		if bypassPDB {
			// The PDB cannot distinguish voters from non-voters; this pod is
			// either provably outside readyVoting or the user explicitly opted in.
			if err := r.Delete(ctx, victim, deleteUID(victim)); err != nil {
				if apierrors.IsNotFound(err) {
					result.RequeueAfter = requeueFast
					break
				}
				return r.failWithStatusProtection(ctx, zk, obs, res, op,
					disruptionFloor(zk, obs, plan.stsReplicas), fmt.Errorf("deleting pod %s: %w", victim.Name, err))
			}
			r.Recorder.Eventf(zk, corev1.EventTypeWarning, "PodDirectRestart",
				"deleted ZooKeeper pod %s directly (PDB bypass)", victim.Name)
		} else {
			uid := victim.UID
			eviction := &policyv1.Eviction{
				Name: victim.Name, Namespace: victim.Namespace,
				DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
			}
			if err := r.SubResource("eviction").Create(ctx, victim, eviction); apierrors.IsTooManyRequests(err) {
				op.Message = fmt.Sprintf("waiting for the disruption budget to allow eviction of %s", victim.Name)
				result.RequeueAfter = requeueNormal
				break
			} else if apierrors.IsNotFound(err) {
				result.RequeueAfter = requeueFast
				break
			} else if err != nil {
				return r.failWithStatusProtection(ctx, zk, obs, res, op,
					disruptionFloor(zk, obs, plan.stsReplicas), fmt.Errorf("evicting pod %s: %w", victim.Name, err))
			}
		}
		logger.Info("restarting ZooKeeper pod", "pod", victim.Name, "role", roleOf(obs, victim.Name))
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "PodRestarted", "restarted ZooKeeper pod %s", victim.Name)
		result.RequeueAfter = requeueProgress

	default:
		wasActive := operationActive(op)
		if zk.Spec.Operation.Stopped && (statefulReplicas(obs.sts) != 0 || len(obs.pods) > 0) {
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
				if deferredMembership {
					op.Message = "membership change pending; operation settled"
				} else {
					op.Message = "cluster is stable"
				}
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

	if obs.storage != nil && obs.storage.Status != metav1.ConditionTrue && result.RequeueAfter == 0 {
		result.RequeueAfter = requeueNormal
	}
	// Leader changes and lost synchronization need not trigger Kubernetes events.
	if !zk.Spec.Operation.Stopped && result.IsZero() {
		result.RequeueAfter = wait.Jitter(requeueStable, 1)
	}
	if err := r.updateStatus(ctx, zk, obs, res, op); err != nil {
		return ctrl.Result{}, err
	}
	return result, nil
}

// resizeOperation labels a StatefulSet replica change. Stopping the cluster
// uses the same resize(0) plan, but must not be presented as a ScaleUp operation.
func resizeOperation(zk *v1alpha1.ZookeeperCluster, plan plannedAction, op v1alpha1.OperationStatus) v1alpha1.OperationStatus {
	if zk.Spec.Operation.Stopped && plan.stsReplicas == 0 {
		return startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhaseScaling, "scaling down to zero")
	}
	return startOperation(op, v1alpha1.OperationTypeScaleUp, v1alpha1.OperationPhaseScaling,
		fmt.Sprintf("waiting for StatefulSet to reach %d replicas", plan.stsReplicas))
}

func (r *ClusterReconciler) checkpoint(ctx context.Context, zk *v1alpha1.ZookeeperCluster, update func(*v1alpha1.ZookeeperClusterStatus)) (ctrl.Result, error) {
	old := zk.DeepCopy()
	update(&zk.Status)
	markUnobservedStorage(zk, &zk.Status.Conditions)
	err := r.Status().Patch(ctx, zk, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
	return ctrl.Result{RequeueAfter: requeueFast}, err
}

func (r *ClusterReconciler) keepRunningRevision(ctx context.Context, zk *v1alpha1.ZookeeperCluster, sts *appsv1.StatefulSet, res *build.Resources, allowMissingStatic bool) error {
	desiredHash := res.ConfigHash
	res.StatefulSet.Spec.Template = *sts.Spec.Template.DeepCopy()
	liveHash := res.StatefulSet.Spec.Template.Annotations[build.ConfigHashAnnotation]
	res.ConfigHash = liveHash
	staticName := ""
	for _, volume := range res.StatefulSet.Spec.Template.Spec.Volumes {
		if volume.Name == build.StaticConfigVolumeName && volume.ConfigMap != nil {
			staticName = volume.ConfigMap.Name
			break
		}
	}
	if staticName == "" {
		return fmt.Errorf("running revision %s has no static-config ConfigMap reference", liveHash)
	}
	if want := build.StaticConfigMapName(zk, liveHash); staticName != want {
		return fmt.Errorf("running revision %s references static ConfigMap %s, want %s", liveHash, staticName, want)
	}

	var static corev1.ConfigMap
	err := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: staticName}, &static)
	switch {
	case err == nil:
		if !ownedObject(&static, zk) {
			return fmt.Errorf("ConfigMap %s is not controlled by %s", static.Name, zk.Name)
		}
		zooCfg, logback := static.Data["zoo.cfg"], static.Data["logback.xml"]
		if build.ConfigHash(zooCfg, logback) != liveHash {
			return fmt.Errorf("static ConfigMap %s content does not match running revision %s", static.Name, liveHash)
		}
		// Build the apply payload separately: the live ConfigMap contains
		// server-owned metadata and can carry fields managed by other clients.
		res.StaticConfig = build.StaticConfigMap(zk, liveHash, zooCfg, logback)
		return nil
	case !apierrors.IsNotFound(err):
		return err
	}

	if desiredHash == liveHash && res.StaticConfig != nil {
		// The desired render can recreate the ConfigMap without changing the running config.
		return nil
	}
	if allowMissingStatic {
		res.StaticConfig = nil
		return nil
	}
	return fmt.Errorf("running revision %s requires static ConfigMap %s, which is missing; restore it or the running config before rebuilding pods", liveHash, staticName)
}

func (r *ClusterReconciler) membershipDisruptionsBlocked(ctx context.Context, zk *v1alpha1.ZookeeperCluster, desired *policyv1.PodDisruptionBudget) (bool, error) {
	var pdb policyv1.PodDisruptionBudget
	err := r.liveReader().Get(ctx, client.ObjectKeyFromObject(desired), &pdb)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return ownedObject(&pdb, zk) && pdb.Spec.MinAvailable != nil && pdb.Spec.MinAvailable.IntValue() >= desired.Spec.MinAvailable.IntValue() &&
		pdb.Status.ObservedGeneration == pdb.Generation && pdb.Status.DisruptionsAllowed == 0 && len(pdb.Status.DisruptedPods) == 0, nil
}

func statefulReplicas(sts *appsv1.StatefulSet) int32 {
	if sts != nil && sts.Spec.Replicas != nil {
		return *sts.Spec.Replicas
	}
	return 0
}

// Account configuration errors freeze workload changes. Keep protecting the
// running voters by raising the disruption floor as their observed state changes.
func (r *ClusterReconciler) tightenDisruptionBudget(ctx context.Context, zk *v1alpha1.ZookeeperCluster, floor int32) error {
	desired := build.PodDisruptionBudget(zk, floor)
	live, err := r.checkOwnership(ctx, zk, desired)
	if err != nil {
		return err
	}
	if live != nil {
		minAvailable := live.(*policyv1.PodDisruptionBudget).Spec.MinAvailable
		if minAvailable != nil && minAvailable.IntValue() >= desired.Spec.MinAvailable.IntValue() {
			return nil
		}
	}
	return r.applyOwnedObject(ctx, zk, desired, live)
}

func (r *ClusterReconciler) apply(ctx context.Context, zk *v1alpha1.ZookeeperCluster, res *build.Resources) error {
	objects := []client.Object{
		res.ConfigMap,
		res.HeadlessService,
		res.ClientService,
		res.AdminService,
		res.MetricsService,
		res.PodDisruptionBudget,
	}
	if res.Discovery != nil {
		objects = append(objects, res.Discovery)
	}
	if res.StaticConfig != nil {
		objects = append(objects, res.StaticConfig)
	}
	objects = append(objects, res.StatefulSet)
	live := make([]client.Object, len(objects))
	for i, obj := range objects {
		if obj == nil {
			continue
		}
		var err error
		live[i], err = r.checkOwnership(ctx, zk, obj)
		if err != nil {
			return err
		}
	}
	for i, obj := range objects {
		if obj == nil {
			continue
		}
		if sts, ok := obj.(*appsv1.StatefulSet); ok && live[i] != nil {
			sts.Spec.VolumeClaimTemplates = live[i].(*appsv1.StatefulSet).Spec.VolumeClaimTemplates
		}
		if err := r.applyOwnedObject(ctx, zk, obj, live[i]); err != nil {
			return err
		}
	}
	if res.Discovery == nil {
		if err := r.deleteDiscoveryIfOwned(ctx, zk); err != nil {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) applyOwnedObject(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obj, live client.Object) error {
	if err := controllerutil.SetControllerReference(zk, obj, r.Scheme); err != nil {
		return err
	}
	gvk, err := apiutil.GVKForObject(obj, r.Scheme)
	if err != nil {
		return err
	}
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	if live == nil {
		if err := r.Create(ctx, obj, client.FieldOwner(build.FieldManager)); err != nil {
			return fmt.Errorf("creating %T %s: %w", obj, obj.GetName(), err)
		}
		return nil
	}
	if err := r.migrateCreateFields(ctx, live); err != nil {
		return fmt.Errorf("migrating managed fields on %T %s: %w", obj, obj.GetName(), err)
	}
	obj.SetResourceVersion(live.GetResourceVersion())
	if err := r.Patch(ctx, obj, client.Apply, client.FieldOwner(build.FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying %T %s: %w", obj, obj.GetName(), err)
	}
	return nil
}

func (r *ClusterReconciler) deleteDiscoveryIfOwned(ctx context.Context, zk *v1alpha1.ZookeeperCluster) error {
	var cm corev1.ConfigMap
	err := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.DiscoveryConfigMapName(zk)}, &cm)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&cm, zk) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, &cm, deleteUID(&cm)))
}

func (r *ClusterReconciler) ensureSuperUser(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (operatorCredential, error) {
	var secret corev1.Secret
	key := client.ObjectKey{Namespace: zk.Namespace, Name: build.SuperUserSecretName(zk)}
	err := r.liveReader().Get(ctx, key, &secret)
	var sts appsv1.StatefulSet
	stsErr := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &sts)
	if stsErr != nil && !apierrors.IsNotFound(stsErr) {
		return operatorCredential{}, stsErr
	}
	if stsErr == nil && !ownedObject(&sts, zk) {
		return operatorCredential{}, fmt.Errorf("StatefulSet %s is not controlled by %s", sts.Name, zk.Name)
	}
	if err == nil {
		if !ownedObject(&secret, zk) || !secret.DeletionTimestamp.IsZero() {
			return operatorCredential{}, fmt.Errorf("secret %s is not available or not controlled by %s", key.Name, zk.Name)
		}
		user := string(secret.Data[superUserNameKey])
		pass := string(secret.Data[superUserPassKey])
		if user == "" || pass == "" {
			return operatorCredential{}, fmt.Errorf("secret %s must contain %q and %q", key.Name, superUserNameKey, superUserPassKey)
		}
		credential := operatorCredential{user, pass}
		if zk.Spec.ClientAuth != nil {
			if user != build.JAASAdminUser || !ptr.Deref(secret.Immutable, false) {
				return operatorCredential{}, fmt.Errorf("secret %s must be the immutable operator SASL credential", key.Name)
			}
			if stsErr == nil && sts.Spec.Template.Annotations[build.JAASAdminHashAnnotation] != credential.hash() {
				return operatorCredential{}, fmt.Errorf("secret %s differs from the SASL credential pinned by the StatefulSet", key.Name)
			}
		} else if stsErr == nil && !templateUsesDigest(&sts.Spec.Template, ensemble.SuperUserDigest(user, pass)) {
			return operatorCredential{}, fmt.Errorf("secret %s differs from the running credential; restore the original Secret", key.Name)
		}
		return credential, nil
	}
	if !apierrors.IsNotFound(err) {
		return operatorCredential{}, err
	}

	if stsErr == nil || zk.Status.RecoveryReplicas != 0 {
		return operatorCredential{}, fmt.Errorf("secret %s is missing; restore the original credential from backup", key.Name)
	}

	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return operatorCredential{}, err
	}
	pass := base64.RawURLEncoding.EncodeToString(raw)
	secret = corev1.Secret{
		Name:      key.Name,
		Namespace: key.Namespace,
		Labels:    build.CommonLabels(zk),
		Type:      corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			superUserNameKey: []byte(defaultUserName),
			superUserPassKey: []byte(pass),
		},
	}
	if zk.Spec.ClientAuth != nil {
		secret.Immutable = new(true)
	}
	if err := controllerutil.SetControllerReference(zk, &secret, r.Scheme); err != nil {
		return operatorCredential{}, err
	}
	if err := r.Create(ctx, &secret); err != nil {
		return operatorCredential{}, fmt.Errorf("creating operator credential Secret %s: %s", key, apierrors.ReasonForError(err))
	}
	return operatorCredential{defaultUserName, pass}, nil
}

func templateUsesDigest(template *corev1.PodTemplateSpec, digest string) bool {
	const prefix = "-Dzookeeper.DigestAuthenticationProvider.superDigest="
	found := false
	for _, container := range template.Spec.Containers {
		if container.Name != build.ZookeeperContainerName {
			continue
		}
		for _, env := range container.Env {
			if env.Name != "SERVER_JVMFLAGS" {
				continue
			}
			for flag := range strings.FieldsSeq(env.Value) {
				if !strings.HasPrefix(flag, prefix) {
					continue
				}
				if flag != prefix+digest {
					return false
				}
				found = true
			}
		}
	}
	return found
}

func (r *ClusterReconciler) seed(zk *v1alpha1.ZookeeperCluster, obs *observed) ([]ensemble.Member, error) {
	if obs.config != nil {
		return build.SeedFromConfig(obs.config), nil
	}
	// No ensemble yet. Prefer the recorded recovery membership, then the pods
	// that exist, and only fall back to the full spec on first create.
	current := zk.Status.RecoveryReplicas
	if obs.sts != nil {
		current = statefulReplicas(obs.sts)
		if current == 0 {
			current = zk.Status.RecoveryReplicas
		}
	}
	if obs.sts == nil && current == 0 {
		return build.SeedMembers(zk, r.ClusterDomain), nil
	}
	members := make([]ensemble.Member, 0, current)
	for ordinal := range current {
		members = append(members, member(ordinal+1, zk, r.ClusterDomain))
	}
	return members, nil
}

func member(id int32, zk *v1alpha1.ZookeeperCluster, clusterDomain string) ensemble.Member {
	return build.EnsembleMember(zk, clusterDomain, id)
}

func (r *ClusterReconciler) observe(ctx context.Context, zk *v1alpha1.ZookeeperCluster, credential operatorCredential) (*observed, error) {
	obs := &observed{}
	var sts appsv1.StatefulSet
	err := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &sts)
	if err == nil {
		if !ownedObject(&sts, zk) {
			return nil, fmt.Errorf("StatefulSet %s is not controlled by %s", sts.Name, zk.Name)
		}
		obs.sts = &sts
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}

	tlsConfig, caHash, err := r.clientTLS(ctx, zk, obs.sts)
	if err != nil {
		return nil, err
	}
	obs.clientTLSCAHash = caHash
	obs.externalClient, err = r.observeExternalClient(ctx, zk)
	if err != nil {
		return nil, err
	}

	pods, unowned, err := r.pods(ctx, zk, obs.sts)
	if err != nil {
		return nil, err
	}
	obs.pods, obs.unownedPods = pods, unowned

	endpoints := r.endpoints(pods, zk.Spec.ClientPort())
	if len(endpoints) == 0 {
		return obs, nil
	}
	adminPort := zk.Spec.Config.AdminServer.Port
	if !zk.Spec.Config.AdminServer.IsEnabled() {
		adminPort = 0
	}
	clientImpl, err := r.dial(ctx, endpoints, credential, zk.Spec.ClientAuth != nil, adminPort, tlsConfig)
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

func (r *ClusterReconciler) observeExternalClient(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (string, error) {
	if zk.Spec.Services.Client.Type != corev1.ServiceTypeLoadBalancer {
		return "", nil
	}
	var service corev1.Service
	key := client.ObjectKey{Namespace: zk.Namespace, Name: build.ClientServiceName(zk)}
	if err := r.liveReader().Get(ctx, key, &service); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	if !ownedObject(&service, zk) {
		return "", nil // apply will report the ownership conflict
	}
	return build.LoadBalancerClientEndpoints(&service, zk.Spec.ClientPort()), nil
}

func (r *ClusterReconciler) dial(ctx context.Context, endpoints []string, credential operatorCredential, sasl bool, adminPort int32, tlsConfig *tls.Config) (ensemble.Client, error) {
	if r.newEnsembleClient != nil {
		return r.newEnsembleClient(ctx, endpoints, credential, sasl, adminPort, tlsConfig)
	}
	if sasl {
		return ensemble.DialSASL(ctx, endpoints, credential.username, credential.password, adminPort, tlsConfig)
	}
	auth := ensemble.SuperUserAuth(credential.username, credential.password)
	return ensemble.Dial(ctx, endpoints, auth, adminPort, tlsConfig)
}

func (r *ClusterReconciler) pods(ctx context.Context, zk *v1alpha1.ZookeeperCluster, sts *appsv1.StatefulSet) ([]corev1.Pod, int32, error) {
	if sts == nil {
		return nil, 0, nil
	}
	var list corev1.PodList
	selector := labels.SelectorFromSet(build.SelectorLabels(zk))
	if err := r.liveReader().List(ctx, &list, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, 0, err
	}
	pods := list.Items[:0]
	for _, pod := range list.Items {
		if ownedObject(&pod, sts) {
			pods = append(pods, pod)
		}
	}
	sortPods(pods)
	return pods, int32(len(list.Items) - len(pods)), nil
}

func (r *ClusterReconciler) endpoints(pods []corev1.Pod, clientPort int32) []string {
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
		if pod.DeletionTimestamp == nil && pod.Status.PodIP != "" {
			add(net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(clientPort))))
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
	markUnobservedStorage(zk, &conditions)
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
		op.Progress, op.PlanHash = "", ""
	}
	op.Type = typ
	op.Phase = phase
	op.Message = message
	return op
}

// waitOperation keeps an active operation visible while the planner waits for
// members to synchronize. Starting a fresh None/Planning operation here would
// clear the type, plan hash and start time of an in-flight upgrade or scale.
func waitOperation(op v1alpha1.OperationStatus, message string) v1alpha1.OperationStatus {
	if operationActive(op) {
		op.Message = message
		return op
	}
	return startOperation(op, v1alpha1.OperationTypeNone, v1alpha1.OperationPhasePlanning, message)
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
	case v1alpha1.OperationPhaseNone, v1alpha1.OperationPhaseCompleted, "":
		return op
	case v1alpha1.OperationPhaseFailed:
		// The reconciler only settles an operation from a stable path, so a
		// failed operation reaching here means the underlying fault has been
		// corrected. Close it so Degraded clears while retaining the cause.
		now := metav1.Now()
		op.Phase = v1alpha1.OperationPhaseCompleted
		op.CompletedAt = &now
		if op.Message == "" {
			op.Message = "recovered from previous failure"
		} else {
			op.Message = "recovered from previous failure: " + op.Message
		}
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

// retryableEnsembleError reports transient ensemble conditions that should be
// re-observed instead of being recorded as a failed operation. A timed-out
// write may already have committed, so the next observation is authoritative.
func retryableEnsembleError(err error) bool {
	return errors.Is(err, ensemble.ErrConflict) || errors.Is(err, context.DeadlineExceeded)
}

// SetupWithManager registers the controller and its watches.
func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controlleroptions.Options{
			MaxConcurrentReconciles: r.MaxConcurrentReconciles,
			ReconciliationTimeout:   90 * time.Second,
		}).
		For(&v1alpha1.ZookeeperCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Secret{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.mapPod),
			builder.WithPredicates(podPredicate())).
		// Accounts Secrets are user-managed, so Owns does not see them.
		Watches(&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.mapAccountsSecret),
			builder.WithPredicates(accountsSecretPredicate())).
		Named("zookeepercluster").
		Complete(r)
}

func (r *ClusterReconciler) mapPod(_ context.Context, obj client.Object) []ctrl.Request {
	name := obj.GetLabels()["app.kubernetes.io/instance"]
	if name == "" {
		return nil
	}
	return []ctrl.Request{{Namespace: obj.GetNamespace(), Name: name}}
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
