package controller

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

func TestShouldDeletePVC(t *testing.T) {
	zk := testZk(3)
	zk.Spec.Storage.Data.ReclaimPolicy = v1alpha1.ReclaimPolicyDelete
	zk.Spec.Storage.TransactionLog = &v1alpha1.StorageVolumeSpec{
		Size:          resource.MustParse("1Gi"),
		ReclaimPolicy: v1alpha1.ReclaimPolicyRetain,
	}

	if !shouldDeletePVC(zk, "data-zk-0") {
		t.Error("data PVC should be deleted when its reclaimPolicy is Delete")
	}
	if shouldDeletePVC(zk, "datalog-zk-0") {
		t.Error("datalog PVC should be retained when its reclaimPolicy is Retain")
	}
	if shouldDeletePVC(zk, "unrelated") {
		t.Error("unrelated PVCs must never be deleted")
	}
}
