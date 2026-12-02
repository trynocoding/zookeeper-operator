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
	var claims corev1.PersistentVolumeClaimList
	if err := r.liveReader().List(ctx, &claims, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{
		Selector: labels.SelectorFromSet(build.SelectorLabels(zk)),
	}); err != nil {
		return err
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		if zk.Status.RecoveryReplicas != 0 && pvcBelongsTo(zk, claim) {
			// A trusted recovery record authorizes reusing this cluster's volumes.
			continue
		}
		return fmt.Errorf("existing PVC %s requires explicit recovery before creating a StatefulSet", claim.Name)
	}
	limit := zk.Spec.Replicas
	if zk.Status.RecoveryReplicas > limit {
		limit = zk.Status.RecoveryReplicas
	}
	for ordinal := int32(0); ordinal < limit; ordinal++ {
		for _, name := range []string{build.DataVolumeName, build.TransactionLogVolumeName} {
			if name == build.TransactionLogVolumeName && zk.Spec.Storage.TransactionLog == nil {
				continue
			}
			key := client.ObjectKey{Namespace: zk.Namespace, Name: name + "-" + build.PodName(zk, ordinal)}
			var claim corev1.PersistentVolumeClaim
			if err := r.liveReader().Get(ctx, key, &claim); err == nil {
				if zk.Status.RecoveryReplicas != 0 && pvcBelongsTo(zk, &claim) {
					continue
				}
				return fmt.Errorf("existing PVC %s requires explicit recovery before creating a StatefulSet", claim.Name)
			} else if !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}
