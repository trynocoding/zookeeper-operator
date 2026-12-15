package v1alpha1

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	zkv1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestExpansionPreflight(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		conflicts                int
		foreign, replace, denied bool
		logVolume, deleting      bool
		request                  string
		attempts                 int
		wantErr                  string
	}{
		{name: "allowed", attempts: 1},
		{name: "transaction log", logVolume: true, attempts: 1},
		{name: "already at target", request: "10Gi"},
		{name: "ahead of target", request: "20Gi"},
		{name: "deleting", deleting: true, wantErr: "is being deleted"},
		{name: "deleting at target", deleting: true, request: "10Gi", wantErr: "is being deleted"},
		{name: "transaction log deleting after conflict", logVolume: true, conflicts: 1, deleting: true, attempts: 1, wantErr: "is being deleted"},
		{name: "storage policy", denied: true, attempts: 1, wantErr: "storage class does not support expansion"},
		{name: "foreign", foreign: true, wantErr: "ownership"},
		{name: "retry after conflict", conflicts: 1, attempts: 2},
		{name: "ownership changed", conflicts: 1, replace: true, attempts: 1, wantErr: "ownership"},
		{name: "bounded retry", conflicts: 10, attempts: 3, wantErr: "retry the update"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := validCluster()
			old.UID = "owner"
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-zk-0", Namespace: old.Namespace, Labels: map[string]string{build.ClusterUIDLabel: string(old.UID)}}}
			path := "spec.storage.data.size"
			if tc.logVolume {
				old.Spec.Storage.TransactionLog = &zkv1.StorageVolumeSpec{Size: resource.MustParse("1Gi")}
				pvc.Name = "datalog-zk-0"
				path = "spec.storage.transactionLog.size"
			}
			if tc.deleting {
				pvc.Finalizers = []string{"test.example.org/hold"}
				if tc.conflicts == 0 {
					now := metav1.Now()
					pvc.DeletionTimestamp = &now
				}
			}
			if tc.foreign {
				pvc.Labels[build.ClusterUIDLabel] = "other"
			}
			size := old.Spec.Storage.Data.Size
			if tc.logVolume {
				size = old.Spec.Storage.TransactionLog.Size
			}
			if tc.request != "" {
				size = resource.MustParse(tc.request)
			}
			pvc.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: size}
			attempts := 0
			c := fake.NewClientBuilder().WithObjects(pvc).WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					attempts++
					options := (&client.PatchOptions{}).ApplyOptions(opts)
					if len(options.DryRun) != 1 || options.DryRun[0] != metav1.DryRunAll || client.ObjectKeyFromObject(obj) != client.ObjectKeyFromObject(pvc) {
						t.Fatal("wrong preflight target or missing dry run")
					}
					var current corev1.PersistentVolumeClaim
					if err := c.Get(ctx, client.ObjectKeyFromObject(pvc), &current); err != nil {
						t.Fatal(err)
					}
					data, err := patch.Data(obj)
					if err != nil {
						t.Fatal(err)
					}
					var delta corev1.PersistentVolumeClaim
					if err := json.Unmarshal(data, &delta); err != nil || delta.ResourceVersion == "" || delta.ResourceVersion != current.ResourceVersion || delta.Spec.Resources.Requests.Storage().String() != "10Gi" {
						t.Fatalf("unexpected expansion patch %s: %v", data, err)
					}
					if attempts <= tc.conflicts {
						current.Labels["changed"] = "true"
						if tc.replace {
							current.Labels[build.ClusterUIDLabel] = "other"
						}
						if err := c.Update(ctx, &current); err != nil {
							t.Fatal(err)
						}
						if tc.deleting {
							if err := c.Delete(ctx, &current); err != nil {
								t.Fatal(err)
							}
						}
						return apierrors.NewConflict(corev1.Resource("persistentvolumeclaims"), pvc.Name, errors.New("stale version"))
					}
					if tc.denied {
						return errors.New("storage class does not support expansion")
					}
					return nil
				},
			}).Build()
			validator := ZookeeperClusterValidator{Reader: c, Client: c}
			next := old.DeepCopy()
			next.Spec.Replicas++
			if _, err := validator.ValidateUpdate(t.Context(), old, next); err != nil || attempts != 0 {
				t.Fatalf("unexpected preflight: %v", err)
			}
			volume := &next.Spec.Storage.Data
			if tc.logVolume {
				volume = next.Spec.Storage.TransactionLog
			}
			volume.Size = resource.MustParse("10Gi")
			_, err := validator.ValidateUpdate(t.Context(), old, next)
			if err != nil && !strings.Contains(err.Error(), path) {
				t.Fatalf("expected error on %s, got %v", path, err)
			}
			if attempts != tc.attempts || (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("attempts=%d error=%v", attempts, err)
			}
		})
	}
}

func TestExpansionPreflightDependencies(t *testing.T) {
	old := validCluster()
	old.Spec.Storage.TransactionLog = &zkv1.StorageVolumeSpec{Size: resource.MustParse("1Gi")}
	next := old.DeepCopy()
	next.Spec.Storage.TransactionLog.Size = resource.MustParse("2Gi")
	c := fake.NewClientBuilder().Build()
	for _, v := range []ZookeeperClusterValidator{{Reader: c}, {Client: c}} {
		if _, err := v.ValidateUpdate(t.Context(), old, next); err == nil || !strings.Contains(err.Error(), "not configured") {
			t.Fatal(err)
		}
	}
	v := ZookeeperClusterValidator{Reader: c, Client: c}
	if _, err := v.ValidateUpdate(t.Context(), old, next); err != nil {
		t.Fatalf("absent transaction log PVC should skip preflight: %v", err)
	}
}
