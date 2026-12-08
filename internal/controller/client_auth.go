package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// An immutable, revision-specific Secret pins the JAAS file for new and old
// pods during the operator-managed rollout. No credentials or hashes of low
// entropy passwords are exposed in the pod template or static ConfigMap.
func (r *ClusterReconciler) ensureServerJAAS(ctx context.Context, zk *v1alpha1.ZookeeperCluster, admin operatorCredential) (string, error) {
	if zk.Spec.ClientAuth == nil {
		return "", nil
	}
	key := client.ObjectKey{Namespace: zk.Namespace, Name: zk.Spec.ClientAuth.UsersSecretName}
	var users corev1.Secret
	if err := r.liveReader().Get(ctx, key, &users); err != nil {
		return "", fmt.Errorf("reading SASL accounts Secret %s: %w", key, err)
	}
	if users.Type != build.JAASUsersSecretType || !ptr.Deref(users.Immutable, false) || !users.DeletionTimestamp.IsZero() {
		return "", fmt.Errorf("SASL accounts Secret %s must be an immutable %s Secret", key, build.JAASUsersSecretType)
	}
	jaas, err := build.RenderServerJAAS(users.Data, admin.password)
	if err != nil {
		return "", fmt.Errorf("invalid SASL accounts Secret %s: %w", key, err)
	}

	// Before the StatefulSet is created, losing the admin Secret permits
	// regeneration. A new credential must select its own immutable JAAS file.
	id := sha256.Sum256([]byte(string(zk.UID) + "\x00" + string(users.UID) + "\x00" + admin.hash() + "\x00v1"))
	key.Name = fmt.Sprintf("%s.jaas-%x", zk.Name, id[:8])
	var existing corev1.Secret
	if err := r.liveReader().Get(ctx, key, &existing); err == nil {
		if !ownedObject(&existing, zk) || !ptr.Deref(existing.Immutable, false) || !existing.DeletionTimestamp.IsZero() ||
			!bytes.Equal(existing.Data[build.JAASConfigKey], []byte(jaas)) {
			return "", fmt.Errorf("managed JAAS Secret %s does not match this cluster revision", key)
		}
		return key.Name, nil
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("reading managed JAAS Secret %s: %w", key, err)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: build.CommonLabels(zk)},
		Type:       corev1.SecretTypeOpaque,
		Immutable:  ptr.To(true),
		Data:       map[string][]byte{build.JAASConfigKey: []byte(jaas)},
	}
	if err := controllerutil.SetControllerReference(zk, secret, r.Scheme); err != nil {
		return "", err
	}
	if err := r.Create(ctx, secret); err != nil {
		// Do not report admission errors that could include a credential value.
		return "", fmt.Errorf("creating managed JAAS Secret %s: %s", key, apierrors.ReasonForError(err))
	}
	return key.Name, nil
}

// mapAccountsSecret enqueues the clusters that use a user-managed accounts Secret.
// Such a Secret is immutable, so changing its accounts means replacing it under the
// same name. The replacement has a new UID and therefore selects a new JAAS revision;
// nothing else would report the change until an unrelated reconcile.
func (r *ClusterReconciler) mapAccountsSecret(ctx context.Context, obj client.Object) []ctrl.Request {
	if !isAccountsSecret(obj) {
		return nil
	}
	var clusters v1alpha1.ZookeeperClusterList
	if err := r.List(ctx, &clusters, client.InNamespace(obj.GetNamespace())); err != nil {
		// The next Secret event or the periodic resync repeats this mapping.
		log.FromContext(ctx).Error(err, "listing clusters that may use an accounts Secret")
		return nil
	}
	var requests []ctrl.Request
	for i := range clusters.Items {
		zk := &clusters.Items[i]
		if zk.Spec.ClientAuth != nil && zk.Spec.ClientAuth.UsersSecretName == obj.GetName() {
			requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(zk)})
		}
	}
	return requests
}

// accountsSecretPredicate keeps the mapping away from every other Secret event,
// including those of the Secrets the Operator renders itself.
func accountsSecretPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return isAccountsSecret(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return isAccountsSecret(e.ObjectNew) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isAccountsSecret(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func isAccountsSecret(obj client.Object) bool {
	secret, ok := obj.(*corev1.Secret)
	return ok && secret.Type == build.JAASUsersSecretType
}
