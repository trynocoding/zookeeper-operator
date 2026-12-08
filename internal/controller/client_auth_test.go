package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// In clientAuth mode the Operator's credential is part of the JAAS file that every
// Pod mounts, so it must stay the one the running StatefulSet was pinned to.
func TestEnsureSuperUserPinsSASLCredential(t *testing.T) {
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts"}
	pinned := operatorCredential{username: build.JAASAdminUser, password: "admin-test-password"}
	owned := func(object client.Object) client.Object {
		if err := controllerutil.SetControllerReference(zk, object, scheme); err != nil {
			t.Fatal(err)
		}
		return object
	}
	credential := func(mutate func(*corev1.Secret)) *corev1.Secret {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: build.SuperUserSecretName(zk), Namespace: zk.Namespace},
			Immutable:  ptr.To(true),
			Data: map[string][]byte{
				superUserNameKey: []byte(pinned.username), superUserPassKey: []byte(pinned.password),
			},
		}
		mutate(secret)
		return owned(secret).(*corev1.Secret)
	}
	running := func(pin string) *appsv1.StatefulSet {
		sts := testSts(3)
		sts.Spec.Template.Annotations = map[string]string{build.JAASAdminHashAnnotation: pin}
		return owned(sts).(*appsv1.StatefulSet)
	}
	now := metav1.Now()
	for _, tt := range []struct {
		name     string
		objects  []client.Object
		recovery int32
		err      string
	}{
		{name: "creates an immutable credential"},
		{name: "accepts the credential pinned by the StatefulSet", objects: []client.Object{
			credential(func(*corev1.Secret) {}), running(pinned.hash()),
		}},
		{name: "rejects a mutable credential", objects: []client.Object{
			credential(func(secret *corev1.Secret) { secret.Immutable = nil }),
		}, err: "immutable operator SASL credential"},
		{name: "rejects another username", objects: []client.Object{
			credential(func(secret *corev1.Secret) { secret.Data[superUserNameKey] = []byte("admin") }),
		}, err: "immutable operator SASL credential"},
		{name: "rejects a replaced credential", objects: []client.Object{
			credential(func(*corev1.Secret) {}), running("replaced-pin"),
		}, err: "differs from the SASL credential pinned"},
		{name: "rejects a terminating credential", objects: []client.Object{
			credential(func(secret *corev1.Secret) {
				secret.DeletionTimestamp = &now
				secret.Finalizers = []string{"test.example/block-deletion"}
			}),
		}, err: "not available or not controlled by"},
		{name: "rejects a credential controlled by another object", objects: []client.Object{
			func() *corev1.Secret {
				secret := credential(func(*corev1.Secret) {})
				secret.OwnerReferences[0].UID = "another-uid"
				return secret
			}(),
		}, err: "not available or not controlled by"},
		{name: "does not regenerate a lost credential during recovery", recovery: 3, err: "restore the original credential"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(tt.objects...).Build(), Scheme: scheme}
			current := zk.DeepCopy()
			current.Status.RecoveryReplicas = tt.recovery
			got, err := r.ensureSuperUser(t.Context(), current)
			var stored corev1.Secret
			readErr := r.Get(t.Context(), client.ObjectKey{Namespace: zk.Namespace, Name: build.SuperUserSecretName(zk)}, &stored)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) || strings.Contains(err.Error(), pinned.password) {
					t.Fatalf("unexpected error %v, want it to contain %q", err, tt.err)
				}
				if len(tt.objects) == 0 && !apierrors.IsNotFound(readErr) {
					t.Fatal("a rejected cluster was given a new credential")
				}
				return
			}
			if got.username != build.JAASAdminUser || got.password == "" {
				t.Fatalf("unexpected Operator credential for %q", got.username)
			}
			if readErr != nil || !ptr.Deref(stored.Immutable, false) || !ownedObject(&stored, current) ||
				string(stored.Data[superUserNameKey]) != build.JAASAdminUser || string(stored.Data[superUserPassKey]) != got.password {
				t.Fatalf("the stored credential is not an owned, immutable SASL account: %v", readErr)
			}
		})
	}
}

func jaasAccounts(namespace, name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Type:       build.JAASUsersSecretType,
		Immutable:  ptr.To(true),
		Data:       map[string][]byte{"app": []byte("app-test-password")},
	}
}

func TestEnsureServerJAASValidatesAccountsSecret(t *testing.T) {
	zk := testZk(3)
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts"}
	now := metav1.Now()
	for _, tt := range []struct {
		name   string
		secret *corev1.Secret
		err    string
	}{
		{name: "missing", err: "not found"},
		{name: "wrong type", secret: func() *corev1.Secret {
			secret := jaasAccounts(zk.Namespace, "accounts")
			secret.Type = corev1.SecretTypeOpaque
			return secret
		}(), err: "immutable zookeeper.operator.io/jaas-users Secret"},
		{name: "mutable", secret: func() *corev1.Secret {
			secret := jaasAccounts(zk.Namespace, "accounts")
			secret.Immutable = nil
			return secret
		}(), err: "immutable zookeeper.operator.io/jaas-users Secret"},
		{name: "terminating", secret: func() *corev1.Secret {
			secret := jaasAccounts(zk.Namespace, "accounts")
			secret.DeletionTimestamp = &now
			secret.Finalizers = []string{"test.example/block-deletion"}
			return secret
		}(), err: "immutable zookeeper.operator.io/jaas-users Secret"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := testScheme(t)
			b := fake.NewClientBuilder().WithScheme(scheme)
			if tt.secret != nil {
				b.WithObjects(tt.secret)
			}
			name, err := (&ClusterReconciler{Client: b.Build(), Scheme: scheme}).ensureServerJAAS(t.Context(), zk, operatorCredential{"super", "admin-test-password"})
			if err == nil || name != "" || !strings.Contains(err.Error(), tt.err) || strings.Contains(err.Error(), "admin-test-password") {
				t.Fatalf("unexpected result %q, %v; want an error containing %q", name, err, tt.err)
			}
		})
	}
}

// A rendered JAAS Secret is immutable and tied to one accounts revision and one
// Operator credential. Anything else must fail instead of being reused or replaced.
func TestEnsureServerJAASRejectsMismatchingRevision(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts"}
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	admin := operatorCredential{username: "super", password: "admin-test-password"}
	reconciler := func(objects ...client.Object) *ClusterReconciler {
		return &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(), Scheme: scheme}
	}
	// Render the genuine revision so the other cases can target its name.
	original := reconciler(jaasAccounts(zk.Namespace, "accounts"))
	name, err := original.ensureServerJAAS(t.Context(), zk, admin)
	if err != nil {
		t.Fatal(err)
	}
	var rendered corev1.Secret
	if err := original.Get(t.Context(), client.ObjectKey{Namespace: zk.Namespace, Name: name}, &rendered); err != nil {
		t.Fatal(err)
	}
	revision := func(mutate func(*corev1.Secret)) *corev1.Secret {
		secret := rendered.DeepCopy()
		mutate(secret)
		return secret
	}
	now := metav1.Now()
	for _, tt := range []struct {
		name   string
		secret *corev1.Secret
	}{
		{"tampered content", revision(func(secret *corev1.Secret) {
			secret.Data[build.JAASConfigKey] = []byte("Server { org.apache.zookeeper.server.auth.DigestLoginModule required user_app=\"untrusted\"; };")
		})},
		{"made mutable", revision(func(secret *corev1.Secret) { secret.Immutable = nil })},
		{"terminating", revision(func(secret *corev1.Secret) {
			secret.DeletionTimestamp = &now
			secret.Finalizers = []string{"test.example/block-deletion"}
		})},
		{"owned elsewhere", revision(func(secret *corev1.Secret) { secret.OwnerReferences = nil })},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := reconciler(jaasAccounts(zk.Namespace, "accounts"), tt.secret).ensureServerJAAS(t.Context(), zk, admin)
			if err == nil || got != "" || !strings.Contains(err.Error(), "does not match this cluster revision") {
				t.Fatalf("unexpected result %q, %v; want the revision to be rejected", got, err)
			}
			if strings.Contains(err.Error(), admin.password) || strings.Contains(err.Error(), "app-test-password") {
				t.Fatalf("error echoes a credential: %v", err)
			}
		})
	}
}

func TestEnsureServerJAASPinsAccountRevisions(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts-v1"}
	users := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: zk.Namespace, Name: "accounts-v1", UID: "accounts-v1-uid"},
		Type:       build.JAASUsersSecretType,
		Immutable:  ptr.To(true),
		Data:       map[string][]byte{"app": []byte("app-test-password")},
	}
	v2 := users.DeepCopy()
	v2.Name, v2.UID = "accounts-v2", "accounts-v2-uid"
	v2.Data["app"] = []byte("second-app-test-password")
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(users, v2).Build(), Scheme: scheme}
	admin := operatorCredential{username: "super", password: "admin-test-password"}
	ctx := t.Context()
	name, err := r.ensureServerJAAS(ctx, zk, admin)
	if err != nil {
		t.Fatal(err)
	}
	var generated corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: name}, &generated); err != nil {
		t.Fatal(err)
	}
	if !ownedObject(&generated, zk) || !ptr.Deref(generated.Immutable, false) ||
		!strings.Contains(string(generated.Data[build.JAASConfigKey]), `user_super="admin-test-password"`) {
		t.Fatal("expected an owned, immutable server JAAS file with a separate Operator account")
	}
	if again, err := r.ensureServerJAAS(ctx, zk, admin); err != nil || again != name {
		t.Fatalf("reconcile did not reuse the matching JAAS Secret: %v", err)
	}
	zk.Spec.ClientAuth.UsersSecretName = v2.Name
	if next, err := r.ensureServerJAAS(ctx, zk, admin); err != nil || next == name {
		t.Fatalf("rotating accounts must pin a new Secret, got %q, %v", next, err)
	}
}

func TestEnsureServerJAASWithRegeneratedBootstrapCredential(t *testing.T) {
	zk := testZk(3)
	zk.UID = "cluster-uid"
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts"}
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	users := jaasAccounts(zk.Namespace, "accounts")
	users.UID = "accounts-uid"
	r := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(users).Build(),
		Scheme: scheme,
	}
	ctx := t.Context()
	original, err := r.ensureSuperUser(ctx, zk)
	if err != nil {
		t.Fatal(err)
	}
	originalRevision, err := r.ensureServerJAAS(ctx, zk, original)
	if err != nil {
		t.Fatal(err)
	}
	var adminSecret corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: build.SuperUserSecretName(zk)}, &adminSecret); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, &adminSecret); err != nil {
		t.Fatal(err)
	}

	regenerated, err := r.ensureSuperUser(ctx, zk)
	if err != nil {
		t.Fatal(err)
	}
	newRevision, err := r.ensureServerJAAS(ctx, zk, regenerated)
	if err != nil {
		t.Fatal(err)
	}
	if newRevision == originalRevision {
		t.Fatal("regenerated credential reused the old JAAS revision")
	}
	for name, credential := range map[string]operatorCredential{originalRevision: original, newRevision: regenerated} {
		var secret corev1.Secret
		if err := r.Get(ctx, client.ObjectKey{Namespace: zk.Namespace, Name: name}, &secret); err != nil {
			t.Fatal(err)
		}
		want, err := build.RenderServerJAAS(users.Data, credential.password)
		if err != nil {
			t.Fatal(err)
		}
		if !ptr.Deref(secret.Immutable, false) || string(secret.Data[build.JAASConfigKey]) != want {
			t.Errorf("JAAS revision %s no longer matches its credential", name)
		}
	}
}

func TestEnsureServerJAASFailsClosedOnInvalidAccounts(t *testing.T) {
	zk := testZk(3)
	zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: "accounts"}
	users := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: zk.Namespace, Name: "accounts"},
		Type:       build.JAASUsersSecretType,
		Immutable:  ptr.To(true),
		Data:       map[string][]byte{"app": []byte("never-echo-this\nprivate-data")},
	}
	scheme := testScheme(t)
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(users).Build(), Scheme: scheme}
	if name, err := r.ensureServerJAAS(t.Context(), zk, operatorCredential{"super", "admin-test-password"}); err == nil || name != "" || strings.Contains(err.Error(), "never-echo-this") {
		t.Fatalf("expected a sanitized Secret validation error, got %q, %v", name, err)
	}
}

// An accounts Secret is immutable, so its accounts change only when it is replaced
// under the same name. That replacement has to reach the clusters that use it.
func TestMapAccountsSecretEnqueuesClustersThatUseIt(t *testing.T) {
	cluster := func(namespace, name, accounts string) *v1alpha1.ZookeeperCluster {
		zk := testZk(3)
		zk.Namespace, zk.Name = namespace, name
		if accounts != "" {
			zk.Spec.ClientAuth = &v1alpha1.ClientAuthSpec{UsersSecretName: accounts}
		}
		return zk
	}
	accounts := jaasAccounts("default", "accounts")
	scheme := testScheme(t)
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		accounts,
		cluster("default", "uses-accounts", "accounts"),
		cluster("default", "uses-other-accounts", "others"),
		cluster("default", "without-client-auth", ""),
		cluster("other-namespace", "uses-accounts-elsewhere", "accounts"),
	).Build()}
	want := []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: "default", Name: "uses-accounts"}}}
	if got := r.mapAccountsSecret(t.Context(), accounts); !reflect.DeepEqual(got, want) {
		t.Fatalf("enqueued %v, want %v", got, want)
	}

	// A failed listing must not take the event handler down with it.
	r = &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(accounts).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("cache is not synced")
		},
	}).Build()}
	if got := r.mapAccountsSecret(t.Context(), accounts); got != nil {
		t.Fatalf("enqueued %v although the clusters could not be listed", got)
	}
}

func TestAccountsSecretPredicate(t *testing.T) {
	accounts := &corev1.Secret{Type: build.JAASUsersSecretType}
	for _, unrelated := range []client.Object{
		&corev1.Secret{Type: corev1.SecretTypeOpaque}, // the Operator's credentials and JAAS files
		&corev1.Secret{Type: corev1.SecretTypeTLS},    // a client TLS certificate
		&corev1.ConfigMap{},                           // not a Secret at all
	} {
		p := accountsSecretPredicate()
		passed := map[string]bool{
			"create": p.Create(event.CreateEvent{Object: unrelated}),
			"update": p.Update(event.UpdateEvent{ObjectNew: unrelated}),
			"delete": p.Delete(event.DeleteEvent{Object: unrelated}),
		}
		for name, pass := range passed {
			if pass {
				t.Errorf("the %s event of a %T reaches the accounts mapping", name, unrelated)
			}
		}
	}
	p := accountsSecretPredicate()
	if !p.Create(event.CreateEvent{Object: accounts}) || !p.Update(event.UpdateEvent{ObjectNew: accounts}) ||
		!p.Delete(event.DeleteEvent{Object: accounts}) {
		t.Error("an accounts Secret event was filtered out")
	}
	if p.Generic(event.GenericEvent{Object: accounts}) {
		t.Error("a generic accounts Secret event was not filtered out")
	}
}
