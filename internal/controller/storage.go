package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// StatefulSet claim templates are immutable. Grow existing PVCs in place and
// reserve new ordinals at the requested size before increasing replicas.
// Never recreate a missing active or recovery claim here.
func (r *ClusterReconciler) reconcileStorage(ctx context.Context, zk *v1alpha1.ZookeeperCluster, obs *observed, desired *appsv1.StatefulSet) error {
	if zk.Spec.Operation.Stopped || len(desired.Spec.VolumeClaimTemplates) == 0 {
		return nil
	}
	obs.storage = &metav1.Condition{Type: ConditionStorageReady, ObservedGeneration: zk.Generation, Status: metav1.ConditionTrue, Reason: "CapacityReady", Message: "all active PVCs have the requested capacity"}
	var list corev1.PersistentVolumeClaimList
	if err := r.liveReader().List(ctx, &list, client.InNamespace(zk.Namespace), client.MatchingLabels{build.ClusterUIDLabel: string(zk.UID)}); err != nil {
		return err
	}
	claims := make(map[string]*corev1.PersistentVolumeClaim, len(list.Items))
	for i := range list.Items {
		claims[list.Items[i].Name] = &list.Items[i]
	}
	current, target := statefulReplicas(obs.sts), statefulReplicas(desired)
	total, ready := 0, 0
	reason, pending := "WaitingForCapacity", ""
	for i := range desired.Spec.VolumeClaimTemplates {
		template := &desired.Spec.VolumeClaimTemplates[i]
		size := template.Spec.Resources.Requests.Storage()
		reserve := false
		if obs.sts != nil {
			for _, old := range obs.sts.Spec.VolumeClaimTemplates {
				if old.Name == template.Name && old.Spec.Resources.Requests.Storage().Cmp(*size) < 0 {
					reserve = true
				}
			}
		}
		for ordinal := int32(0); ordinal < target; ordinal++ {
			total++
			name := template.Name + "-" + build.PodName(zk, ordinal)
			claim := claims[name]
			if claim == nil {
				if reserve && ordinal >= current && zk.Status.RecoveryReplicas == 0 {
					pvc := template.DeepCopy()
					pvc.Name, pvc.Namespace = name, zk.Namespace
					if err := r.Create(ctx, pvc); err != nil {
						return fmt.Errorf("reserving PVC %s: %w", name, err)
					}
				}
				if pending == "" {
					pending = name
				}
				continue
			}
			if !claim.DeletionTimestamp.IsZero() {
				return fmt.Errorf("PVC %s is being deleted", name)
			}
			if claim.Spec.Resources.Requests.Storage().Cmp(*size) < 0 {
				old := claim.DeepCopy()
				claim.Spec.Resources.Requests[corev1.ResourceStorage] = size.DeepCopy()
				// ResourceVersion prevents patching a same-name replacement.
				if err := r.Patch(ctx, claim, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
					return fmt.Errorf("expanding PVC %s to %s: %w", name, size.String(), err)
				}
			}
			fsPending := false
			for _, condition := range claim.Status.Conditions {
				if condition.Type == corev1.PersistentVolumeClaimFileSystemResizePending && condition.Status == corev1.ConditionTrue {
					fsPending = true
				}
			}
			switch {
			case fsPending:
				reason, pending = "FileSystemResizePending", name
			case claim.Status.Phase == corev1.ClaimBound && claim.Status.Capacity.Storage().Cmp(*size) >= 0:
				ready++
			case pending == "":
				pending = name
			}
		}
	}
	if ready < total {
		obs.storage.Status = metav1.ConditionFalse
		obs.storage.Reason = reason
		obs.storage.Message = fmt.Sprintf("%d/%d active PVCs ready; waiting for %s", ready, total, pending)
	}
	return nil
}
