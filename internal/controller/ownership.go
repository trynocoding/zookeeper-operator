package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/csaupgrade"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func (r *ClusterReconciler) liveReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func ownedObject(obj client.Object, owner metav1.Object) bool {
	return owner.GetUID() != "" && metav1.IsControlledBy(obj, owner)
}

func (r *ClusterReconciler) checkOwnership(ctx context.Context, owner *v1alpha1.ZookeeperCluster, desired client.Object) (client.Object, error) {
	live := desired.DeepCopyObject().(client.Object)
	err := r.liveReader().Get(ctx, client.ObjectKeyFromObject(desired), live)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !ownedObject(live, owner) {
		return nil, fmt.Errorf("%T %s already exists and is not controlled by %s (UID %s)", live, live.GetName(), owner.Name, owner.UID)
	}
	return live, nil
}

// The initial create reserves the name without adopting an existing object. Transfer
// the resulting Update fields to SSA so list entries can be removed on later applies.
func (r *ClusterReconciler) migrateCreateFields(ctx context.Context, live client.Object) error {
	patch, err := csaupgrade.UpgradeManagedFieldsPatch(live, sets.New(build.FieldManager), build.FieldManager)
	if err != nil || patch == nil {
		return err
	}
	return r.Patch(ctx, live, client.RawPatch(types.JSONPatchType, patch))
}

func deleteUID(obj client.Object) client.Preconditions {
	uid := obj.GetUID()
	return client.Preconditions{UID: &uid}
}

func pvcBelongsTo(zk *v1alpha1.ZookeeperCluster, pvc *corev1.PersistentVolumeClaim) bool {
	return zk.UID != "" && pvc.Labels[build.ClusterUIDLabel] == string(zk.UID)
}

// Existing volume claim templates cannot be updated. Leave old, unattributed PVCs
// eligible for use by their existing StatefulSet and outside automatic deletion.
func preserveClaimTemplateIdentity(live, desired *appsv1.StatefulSet) {
	for i := range desired.Spec.VolumeClaimTemplates {
		claim := &desired.Spec.VolumeClaimTemplates[i]
		for _, previous := range live.Spec.VolumeClaimTemplates {
			if claim.Name == previous.Name && previous.Labels[build.ClusterUIDLabel] == "" {
				delete(claim.Labels, build.ClusterUIDLabel)
				break
			}
		}
	}
}

func (r *ClusterReconciler) checkBootstrapPVCs(ctx context.Context, zk *v1alpha1.ZookeeperCluster) error {
	recovery := zk.Status.RecoveryReplicas
	if recovery < 0 || recovery > 255 {
		return fmt.Errorf("status.recoveryReplicas must be between 0 and 255, got %d", recovery)
	}
	var claims corev1.PersistentVolumeClaimList
	if err := r.liveReader().List(ctx, &claims, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{
		Selector: labels.SelectorFromSet(build.SelectorLabels(zk)),
	}); err != nil {
		return err
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		if recovery != 0 && pvcBelongsTo(zk, claim) {
			// A trusted recovery record authorizes reusing this cluster's volumes.
			continue
		}
		return fmt.Errorf("existing PVC %s requires explicit recovery before creating a StatefulSet", claim.Name)
	}
	limit := zk.Spec.Replicas
	if recovery > limit {
		limit = recovery
	}
	for ordinal := int32(0); ordinal < limit; ordinal++ {
		for _, name := range expectedVolumeNames(zk) {
			key := client.ObjectKey{Namespace: zk.Namespace, Name: name + "-" + build.PodName(zk, ordinal)}
			var claim corev1.PersistentVolumeClaim
			err := r.liveReader().Get(ctx, key, &claim)
			switch {
			case err == nil:
				required := recovery != 0 && ordinal < recovery
				if required && !claim.DeletionTimestamp.IsZero() {
					return fmt.Errorf("recorded recovery PVC %s is being deleted", claim.Name)
				}
				if recovery != 0 && pvcBelongsTo(zk, &claim) {
					continue
				}
				return fmt.Errorf("existing PVC %s requires explicit recovery before creating a StatefulSet", claim.Name)
			case apierrors.IsNotFound(err):
				if recovery != 0 && ordinal < recovery {
					return fmt.Errorf("recorded recovery requires PVC %s to exist; restore the original volume before resuming", key.Name)
				}
				continue
			default:
				return err
			}
		}
	}
	return nil
}

// checkScaleUpPVCs verifies PVCs that already exist for new ordinals. Missing
// PVCs are fine: the StatefulSet controller creates them from the templates.
func (r *ClusterReconciler) checkScaleUpPVCs(ctx context.Context, zk *v1alpha1.ZookeeperCluster, sts *appsv1.StatefulSet, from, to int32) error {
	if sts == nil || to <= from {
		return nil
	}
	for i := range sts.Spec.VolumeClaimTemplates {
		template := &sts.Spec.VolumeClaimTemplates[i]
		for ordinal := from; ordinal < to; ordinal++ {
			name := template.Name + "-" + build.PodName(zk, ordinal)
			var claim corev1.PersistentVolumeClaim
			err := r.liveReader().Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: name}, &claim)
			switch {
			case apierrors.IsNotFound(err):
				continue
			case err != nil:
				return err
			case !claim.DeletionTimestamp.IsZero():
				return fmt.Errorf("PVC %s is being deleted; wait for deletion before scaling up", name)
			case !pvcBelongsTo(zk, &claim):
				return fmt.Errorf("PVC %s already exists and is not owned by %s (expected label %s=%s); label or remove it explicitly", name, zk.Name, build.ClusterUIDLabel, zk.UID)
			}
		}
	}
	return nil
}

func expectedVolumeNames(zk *v1alpha1.ZookeeperCluster) []string {
	names := make([]string, 0, 2)
	if !zk.Spec.Storage.Data.Ephemeral {
		names = append(names, build.DataVolumeName)
	}
	if zk.Spec.Storage.TransactionLog != nil && !zk.Spec.Storage.TransactionLog.Ephemeral {
		names = append(names, build.TransactionLogVolumeName)
	}
	return names
}
