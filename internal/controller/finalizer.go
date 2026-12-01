package controller

import (
	"context"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// finalize implements the data-retention contract: the StatefulSet and pods are removed
// first, then PVCs are deleted only for volumes whose reclaimPolicy is Delete.
func (r *ClusterReconciler) finalize(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(zk, build.Finalizer) {
		return ctrl.Result{}, nil
	}

	var sts appsv1.StatefulSet
	err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.Name(zk)}, &sts)
	switch {
	case err == nil:
		if sts.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, &sts, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: requeueFast}, nil
	case !apierrors.IsNotFound(err):
		return ctrl.Result{}, err
	}

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{
		Selector: labels.SelectorFromSet(build.SelectorLabels(zk)),
	}); err != nil {
		return ctrl.Result{}, err
	}
	if len(pods.Items) > 0 {
		for i := range pods.Items {
			if pods.Items[i].DeletionTimestamp != nil {
				continue
			}
			if err := r.Delete(ctx, &pods.Items[i], client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: requeueFast}, nil
	}

	var pvcs corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcs, client.InNamespace(zk.Namespace), client.MatchingLabelsSelector{
		Selector: labels.SelectorFromSet(build.VolumeClaimLabels(zk)),
	}); err != nil {
		return ctrl.Result{}, err
	}
	retained := 0
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if !shouldDeletePVC(zk, pvc.Name) {
			retained++
			continue
		}
		if pvc.DeletionTimestamp == nil {
			if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: requeueFast}, nil
	}
	if len(pvcs.Items) > 0 && retained == len(pvcs.Items) {
		r.Recorder.Eventf(zk, corev1.EventTypeNormal, "PVCsRetained",
			"retained %d PVCs according to storage reclaimPolicy", retained)
	}

	var cm corev1.ConfigMap
	err = r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.DiscoveryConfigMapName(zk)}, &cm)
	if err == nil && metav1.IsControlledBy(&cm, zk) {
		if err := r.Delete(ctx, &cm); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	} else if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	controllerutil.RemoveFinalizer(zk, build.Finalizer)
	if err := r.Update(ctx, zk); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func shouldDeletePVC(zk *v1alpha1.ZookeeperCluster, pvcName string) bool {
	// StatefulSet volume claim names are "<volumeName>-<podName>".
	if strings.HasPrefix(pvcName, build.DataVolumeName+"-") {
		return zk.Spec.Storage.Data.ReclaimPolicy == v1alpha1.ReclaimPolicyDelete
	}
	if zk.Spec.Storage.TransactionLog != nil && strings.HasPrefix(pvcName, build.TransactionLogVolumeName+"-") {
		return zk.Spec.Storage.TransactionLog.ReclaimPolicy == v1alpha1.ReclaimPolicyDelete
	}
	return false
}
