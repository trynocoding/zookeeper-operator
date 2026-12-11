//go:build parity_controller_oracle

// This test adapter is compiled into the archived Go controller package.
package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

type parityInput struct {
	Op          string                         `json:"op"`
	Cluster     v1alpha1.ZookeeperCluster      `json:"cluster"`
	Domain      string                         `json:"domain"`
	Now         metav1.Time                    `json:"now"`
	StatefulSet *appsv1.StatefulSet            `json:"stateful_set"`
	Pods        []corev1.Pod                   `json:"pods"`
	Config      *string                        `json:"config"`
	Members     []ensemble.MemberStatus        `json:"members"`
	UnownedPods int32                          `json:"unowned_pods"`
	External    string                         `json:"external"`
	Resources   *parityResources               `json:"resources"`
	Operation   v1alpha1.OperationStatus       `json:"operation"`
	Transition  string                         `json:"transition"`
	Kind        v1alpha1.OperationType         `json:"kind"`
	Phase       v1alpha1.OperationPhase        `json:"phase"`
	Message     string                         `json:"message"`
	Claims      []corev1.PersistentVolumeClaim `json:"claims"`
	Discovery   *corev1.ConfigMap              `json:"discovery"`
	PDB         *policyv1.PodDisruptionBudget  `json:"pdb"`
	From        int32                          `json:"from"`
	To          int32                          `json:"to"`
}
type parityResources struct {
	StatefulSet *appsv1.StatefulSet `json:"stateful_set"`
	ConfigHash  string              `json:"config_hash"`
	Discovery   *corev1.ConfigMap   `json:"discovery"`
}

func EvaluateParity(raw []byte) (any, error) {
	var in parityInput
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return nil, err
	}
	start := time.Now()
	r := ClusterReconciler{ClusterDomain: in.Domain}
	switch in.Op {
	case "controller_snapshot":
		return r.paritySnapshot(in, start)
	case "controller_operation":
		op := in.Operation
		switch in.Transition {
		case "start":
			op = startOperation(op, in.Kind, in.Phase, in.Message)
		case "wait":
			op = waitOperation(op, in.Message)
		case "complete":
			op = completedOperation(op, in.Message)
		case "fail":
			op = failedOperation(op, errors.New(in.Message))
		case "settle":
			op = settleOperation(op)
		case "normalize":
			op = normalizeOperation(op)
		default:
			return nil, fmt.Errorf("unknown operation transition %q", in.Transition)
		}
		parityOperationTimes(&op, start, in.Now)
		return map[string]any{"operation": op}, nil
	case "controller_entry":
		return r.parityEntry(in, start)
	case "controller_storage":
		return r.parityStorage(in)
	default:
		return nil, fmt.Errorf("unknown controller operation %q", in.Op)
	}
}

func (r *ClusterReconciler) parityStorage(in parityInput) (any, error) {
	objects := make([]client.Object, 0, len(in.Claims))
	for i := range in.Claims {
		objects = append(objects, &in.Claims[i])
	}
	r.Client = fake.NewClientBuilder().WithObjects(objects...).Build()
	var err error
	switch in.Transition {
	case "bootstrap":
		err = r.checkBootstrapPVCs(context.Background(), &in.Cluster)
	case "scale_up":
		err = r.checkScaleUpPVCs(context.Background(), &in.Cluster, in.StatefulSet, in.From, in.To)
	default:
		return nil, fmt.Errorf("unknown storage operation %q", in.Transition)
	}
	if err != nil {
		return map[string]any{"error": err.Error()}, nil
	}
	return map[string]any{"error": ""}, nil
}

func (r *ClusterReconciler) paritySnapshot(in parityInput, start time.Time) (any, error) {
	zk := &in.Cluster
	obs := &observed{sts: in.StatefulSet, pods: in.Pods, members: in.Members, unownedPods: in.UnownedPods, externalClient: in.External}
	sortPods(obs.pods)
	if in.Config != nil {
		cfg, err := ensemble.ParseConfig(*in.Config)
		if err != nil {
			return nil, err
		}
		obs.config = cfg
	}
	plan := r.plan(zk, obs)
	prioritize := r.shouldPrioritizeMembership(zk, obs, plan)
	deferred := isMembershipAction(plan.kind) && upgradeOperationActive(zk.Status.Operation) && !prioritize
	effective := plan
	floorDesired := zk.Spec.Replicas
	if deferred {
		effective.kind, effective.stsReplicas = actionNone, statefulReplicas(obs.sts)
		floorDesired = statefulReplicas(obs.sts)
	}
	floor := disruptionFloor(zk, obs, floorDesired)
	seed, err := r.seed(zk, obs)
	if err != nil {
		return nil, err
	}
	result := map[string]any{
		"raw_plan": parityPlan(plan), "membership_deferred": deferred, "prioritize_membership": prioritize,
		"seed_b64": parityBytes(build.RenderDynamicSeed(seed)), "floor": floor,
		"available": available(obs, zk), "ready_voting": readyVoting(obs), "leader": leaderPod(obs),
		"recovery_satisfied": recoverySatisfied(zk, obs), "join_seed": nil,
	}
	if data := r.joinSeed(zk, obs); data != "" {
		result["join_seed"] = map[string]any{
			"data_b64": parityBytes(data),
			"id":       zk.Status.PendingJoin,
			"version":  fmt.Sprintf("%x", obs.config.Version),
		}
	}
	var res *build.Resources
	var desired *appsv1.StatefulSet
	if in.Resources != nil {
		desired = in.Resources.StatefulSet
		res = &build.Resources{StatefulSet: desired, ConfigHash: in.Resources.ConfigHash, Discovery: in.Resources.Discovery}
	}
	status := r.computeStatus(zk, obs, res, in.Operation)
	parityStatusTimes(&status, start, in.Now)
	result["status"] = status
	result["effective_plan"] = parityPlan(effective)
	result["rollout"] = nil
	if desired != nil {
		revision := desired.Spec.Template.Annotations[build.RevisionAnnotation]
		hash := planHash(zk, res)
		pod, bypass, err := r.chooseRolloutVictim(zk, obs, desired)
		total, updated := rolloutProgress(obs, desired)
		var approval, victim, failure string
		if obs.sts != nil && statefulReplicas(obs.sts) > 0 && zk.Spec.Upgrade.Strategy == v1alpha1.UpgradeStrategyManual &&
			obs.sts.Spec.Template.Annotations[build.RevisionAnnotation] != revision && !upgradeApproved(zk, hash) {
			approval = hash
		}
		if pod != nil {
			victim = pod.Name
		}
		if err != nil {
			failure = err.Error()
		}
		result["rollout"] = map[string]any{
			"force": r.canForceRollout(zk, obs, effective, revision), "needed": needsRollout(obs, desired),
			"proved_revision": revisionHasServingVoter(obs, revision), "total": total, "updated": updated,
			"hash": hash, "approval": approval, "victim": victim, "bypass_pdb": bypass, "error": failure,
		}
	}
	if in.PDB != nil {
		r.Client = fake.NewClientBuilder().WithObjects(in.PDB).Build()
		protected, err := r.membershipDisruptionsBlocked(context.Background(), zk, build.PodDisruptionBudget(zk, floor))
		if err != nil {
			return nil, err
		}
		result["disruptions_blocked"] = protected
		gated := effective
		if statefulReplicas(obs.sts) > 0 && !zk.Spec.Operation.Stopped &&
			(gated.kind == actionResize || gated.kind == actionShrink || gated.kind == actionAddMember || gated.kind == actionRemoveMember) && !protected {
			gated.kind = actionWait
			gated.stsReplicas = statefulReplicas(obs.sts)
			gated.message = "waiting for the disruption budget to block concurrent evictions"
		}
		result["plan_after_gate"] = parityPlan(gated)
	}
	return result, nil
}

func parityPlan(plan plannedAction) map[string]any {
	result := map[string]any{"kind": plan.kind, "replicas": plan.stsReplicas}
	switch plan.kind {
	case actionWait:
		result["message"] = plan.message
	case actionAddMember:
		result["member_b64"] = parityBytes(plan.member.ServerLine())
	case actionRemoveMember:
		result["remove_id"] = plan.removeID
	}
	return result
}

func parityBytes(data string) string {
	return base64.StdEncoding.EncodeToString([]byte(data))
}

func parityOperationTimes(op *v1alpha1.OperationStatus, start time.Time, now metav1.Time) {
	if op.StartedAt != nil {
		parityTime(op.StartedAt, start, now)
	}
	if op.CompletedAt != nil {
		parityTime(op.CompletedAt, start, now)
	}
}

func parityStatusTimes(status *v1alpha1.ZookeeperClusterStatus, start time.Time, now metav1.Time) {
	for i := range status.Conditions {
		parityTime(&status.Conditions[i].LastTransitionTime, start, now)
	}
	parityOperationTimes(&status.Operation, start, now)
}

func parityTime(value *metav1.Time, start time.Time, now metav1.Time) {
	if !value.Time.Before(start) && !value.Time.After(time.Now()) {
		*value = now
	}
}

type parityEnsemble struct {
	config  *ensemble.Config
	members []ensemble.MemberStatus
}

func (e parityEnsemble) Config(context.Context) (*ensemble.Config, error) { return e.config, nil }
func (e parityEnsemble) Status(context.Context, []ensemble.PodRef) ([]ensemble.MemberStatus, error) {
	return e.members, nil
}
func (e parityEnsemble) Close() error { return nil }
func (e parityEnsemble) AddMember(context.Context, ensemble.Member, int64) error {
	return errors.New("member add attempted before checkpoint")
}
func (e parityEnsemble) RemoveMember(context.Context, int32, int64) error {
	return errors.New("member remove attempted before checkpoint")
}
func (e parityEnsemble) ConfirmConfig(context.Context, int64) error {
	return errors.New("config confirmation attempted before checkpoint")
}

// Exercise the actual Reconcile entry point and capture its mutations and events.
func (r *ClusterReconciler) parityEntry(in parityInput, start time.Time) (any, error) {
	var writes = []map[string]any{}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	zk := &in.Cluster
	objects := []client.Object{zk}
	if in.StatefulSet != nil {
		objects = append(objects, in.StatefulSet)
	}
	if in.Discovery != nil {
		objects = append(objects, in.Discovery)
	}
	for i := range in.Claims {
		objects = append(objects, &in.Claims[i])
	}
	if in.Config != nil {
		config, err := ensemble.ParseConfig(*in.Config)
		if err != nil {
			return nil, err
		}
		r.NewEnsembleClient = func(context.Context, []string, string, int32) (ensemble.Client, error) {
			return parityEnsemble{config, in.Members}, nil
		}
		credential := operatorCredential{"parity", "fixture"}
		if in.StatefulSet == nil {
			return nil, errors.New("checkpoint fixture requires StatefulSet")
		}
		owners := in.StatefulSet.OwnerReferences
		in.StatefulSet.Spec.Template.Spec.Containers = []corev1.Container{{
			Name: build.ZookeeperContainerName,
			Env:  []corev1.EnvVar{{Name: "SERVER_JVMFLAGS", Value: "-Dzookeeper.DigestAuthenticationProvider.superDigest=" + ensemble.SuperUserDigest(credential.username, credential.password)}},
		}}
		objects = append(objects, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: build.SuperUserSecretName(zk), Namespace: zk.Namespace, OwnerReferences: owners},
			Data:       map[string][]byte{superUserNameKey: []byte(credential.username), superUserPassKey: []byte(credential.password)},
		})
		for i := range in.Pods {
			pod := &in.Pods[i]
			controller := true
			pod.Labels = build.SelectorLabels(zk)
			pod.OwnerReferences = []metav1.OwnerReference{{UID: in.StatefulSet.UID, Controller: &controller}}
			pod.Status.PodIP = fmt.Sprintf("192.0.2.%d", i+1)
			objects = append(objects, pod)
		}
	}
	intercept := interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			return fmt.Errorf("unexpected create of %T %s", obj, obj.GetName())
		},
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			opt := (&client.DeleteOptions{}).ApplyOptions(opts)
			writes = append(writes, map[string]any{"action": "delete", "object": fmt.Sprintf("%T", obj), "name": obj.GetName(), "preconditions": opt.Preconditions, "propagation": opt.PropagationPolicy})
			return nil
		},
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, patch client.Patch, _ ...client.PatchOption) error {
			data, err := patch.Data(obj)
			writes = append(writes, map[string]any{"action": "patch", "patch": json.RawMessage(data)})
			return err
		},
		SubResourcePatch: func(_ context.Context, _ client.Client, sub string, obj client.Object, patch client.Patch, _ ...client.SubResourcePatchOption) error {
			if sub != "status" {
				return fmt.Errorf("unexpected subresource %s", sub)
			}
			// Capture the patch before replacing its new transition times.
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			var delta map[string]json.RawMessage
			if err := json.Unmarshal(data, &delta); err != nil {
				return err
			}
			if raw := delta["status"]; raw != nil {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(raw, &fields); err != nil {
					return err
				}
				if raw := fields["conditions"]; raw != nil {
					var conditions []metav1.Condition
					if err := json.Unmarshal(raw, &conditions); err != nil {
						return err
					}
					// The wire format already rounded metav1.Time to seconds.
					for i := range conditions {
						parityTime(&conditions[i].LastTransitionTime, start.Truncate(time.Second), in.Now)
					}
					fields["conditions"], err = json.Marshal(conditions)
					if err != nil {
						return err
					}
					delta["status"], err = json.Marshal(fields)
					if err != nil {
						return err
					}
				}
			}
			writes = append(writes, map[string]any{"action": "status", "patch": delta})
			return nil
		},
	}
	r.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(zk).WithInterceptorFuncs(intercept).Build()
	recorder := record.NewFakeRecorder(32)
	r.Recorder = recorder
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: zk.Namespace, Name: zk.Name}})
	if err != nil {
		return nil, err
	}
	events := []string{}
	for len(recorder.Events) > 0 {
		events = append(events, strings.TrimSpace(<-recorder.Events))
	}
	return map[string]any{"writes": writes, "events": events, "requeue": result.Requeue, "requeue_seconds": int(result.RequeueAfter / time.Second)}, nil
}
