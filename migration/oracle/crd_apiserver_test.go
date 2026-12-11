package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestCRDAPIServer(t *testing.T) {
	rustOracle := os.Getenv("ZK_CRD_RUST_ORACLE")
	if rustOracle == "" {
		t.Skip("use differential-test.sh envtest-crd")
	}
	fixtures := readOracleFixtures(t, os.Getenv("ZK_CRD_FIXTURE"))
	useExisting := false
	env := &envtest.Environment{
		UseExistingCluster:    &useExisting,
		BinaryAssetsDirectory: os.Getenv("KUBEBUILDER_ASSETS"),
		CRDDirectoryPaths:     []string{"../../config/crd/bases"},
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	cli, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	clusters := cli.Resource(schema.GroupVersionResource{
		Group: "zookeeper.operator.io", Version: "v1alpha1", Resource: "zookeeperclusters",
	}).Namespace("default")

	for _, tc := range []struct {
		id           string
		invalidField string
	}{
		{id: "omitted"},
		{id: "explicit-false-and-zero"},
		{id: "null-optionals"},
		{id: "quantity-forms"},
		{id: "zero-termination", invalidField: "spec.scheduling.terminationGracePeriodSeconds"},
		{id: "invalid-replicas-for-schema", invalidField: "spec.replicas"},
	} {
		t.Run(tc.id, func(t *testing.T) {
			item, ok := fixtures[tc.id]
			if !ok {
				t.Fatalf("fixture is missing case %s", tc.id)
			}
			goWire, rustWire := encodeCRDPair(t, item, rustOracle)
			goSpec := storeCRD(t, clusters, goWire, "go-"+tc.id, tc.invalidField)
			rustSpec := storeCRD(t, clusters, rustWire, "rust-"+tc.id, tc.invalidField)
			if !reflect.DeepEqual(goSpec, rustSpec) {
				t.Fatalf("persisted spec mismatch\nGo   %#v\nRust %#v", goSpec, rustSpec)
			}
			switch tc.id {
			case "omitted":
				expectCRDField(t, goSpec, int64(3), "replicas")
				expectCRDField(t, goSpec, "0", "storage", "data", "size")
				rawSpec := storeCRD(t, clusters, rawCRD(t, item), "raw-omitted", "")
				expectCRDField(t, rawSpec, "20Gi", "storage", "data", "size")
			case "explicit-false-and-zero":
				expectCRDField(t, goSpec, false, "config", "adminServer", "enabled")
				expectCRDField(t, goSpec, false, "config", "metrics", "enabled")
				expectCRDField(t, goSpec, int64(0), "config", "maxClientCnxns")
				expectCRDField(t, goSpec, "", "storage", "data", "storageClassName")
			case "null-optionals":
				expectCRDField(t, goSpec, true, "config", "adminServer", "enabled")
				expectCRDField(t, goSpec, int64(60), "config", "maxClientCnxns")
				rawSpec := storeCRD(t, clusters, rawCRD(t, item), "raw-null-optionals", "")
				expectCRDField(t, rawSpec, true, "config", "adminServer", "enabled")
				expectCRDField(t, rawSpec, "20Gi", "storage", "data", "size")
			case "quantity-forms":
				expectCRDField(t, goSpec, "1536Mi", "storage", "data", "size")
				expectCRDField(t, goSpec, "1500m", "resources", "requests", "cpu")
			}
		})
	}
	t.Run("status-subresource", func(t *testing.T) {
		item, ok := fixtures["status-subresource"]
		if !ok {
			t.Fatal("fixture is missing status-subresource")
		}
		goWire, rustWire := encodeCRDPair(t, item, rustOracle)
		goStatus := storeCRDStatus(t, clusters, goWire, "go-status")
		rustStatus := storeCRDStatus(t, clusters, rustWire, "rust-status")
		if !reflect.DeepEqual(goStatus, rustStatus) {
			t.Fatalf("persisted status mismatch\nGo   %#v\nRust %#v", goStatus, rustStatus)
		}
		expectCRDField(t, goStatus, int64(9223372036854775807), "observedGeneration")
		expectCRDField(t, goStatus, "Scaling", "operation", "phase")
		members, found, err := unstructured.NestedSlice(goStatus, "members")
		if err != nil || !found || len(members) != 1 {
			t.Fatalf("expected one persisted member, got %#v: %v", members, err)
		}
		member, ok := members[0].(map[string]any)
		if !ok {
			t.Fatalf("expected member object, got %#v", members[0])
		}
		expectCRDField(t, member, false, "ready")
	})
}

func rawCRD(t *testing.T, item fixture) json.RawMessage {
	t.Helper()
	var raw struct {
		Object json.RawMessage `json:"object"`
	}
	if err := json.Unmarshal(item.Input, &raw); err != nil {
		t.Fatal(err)
	}
	return raw.Object
}

func readOracleFixtures(t *testing.T, path string) map[string]fixture {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	items := make(map[string]fixture)
	seen := make(map[string]bool)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		var item fixture
		if err := decodeFixture(scanner.Bytes(), "check", seen, &item); err != nil {
			t.Fatal(err)
		}
		items[item.ID] = item
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return items
}

func encodeCRDPair(t *testing.T, item fixture, rustOracle string) ([]byte, []byte) {
	t.Helper()
	goResult, err := evaluate(item.Input)
	if err != nil {
		t.Fatal(err)
	}
	goCRD, ok := goResult.(crdResult)
	if !ok || goCRD.Error != "" || goCRD.Object == nil {
		t.Fatalf("expected a typed Go CRD, got %#v", goResult)
	}
	goWire, err := json.Marshal(goCRD.Object)
	if err != nil {
		t.Fatal(err)
	}
	item.Want = nil
	request, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), rustOracle)
	cmd.Stdin = bytes.NewReader(append(request, '\n'))
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("Rust oracle: %v", err)
	}
	var response struct {
		ID     string `json:"id"`
		Result struct {
			Object json.RawMessage `json:"object"`
		} `json:"result"`
	}
	if err := json.Unmarshal(output, &response); err != nil || response.ID != item.ID || len(response.Result.Object) == 0 {
		t.Fatalf("invalid Rust response %s: %v", output, err)
	}
	return goWire, response.Result.Object
}

func storeCRD(t *testing.T, clusters dynamic.ResourceInterface, raw []byte, name, invalidField string) map[string]any {
	t.Helper()
	var obj unstructured.Unstructured
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatal(err)
	}
	obj.SetName(name)
	obj.SetNamespace("default")
	_, err := clusters.Create(t.Context(), &obj, metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict})
	if invalidField != "" {
		var status *apierrors.StatusError
		if !errors.As(err, &status) || status.ErrStatus.Code != 422 || status.ErrStatus.Reason != metav1.StatusReasonInvalid {
			t.Fatalf("expected 422 Invalid for %s, got %v", invalidField, err)
		}
		if status.ErrStatus.Details != nil {
			for _, cause := range status.ErrStatus.Details.Causes {
				if cause.Field == invalidField {
					return nil
				}
			}
		}
		t.Fatalf("expected invalid field %s, got %v", invalidField, err)
	}
	if err != nil {
		t.Fatal(err)
	}
	live, err := clusters.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec, found, err := unstructured.NestedMap(live.Object, "spec")
	if err != nil || !found {
		t.Fatalf("persisted spec missing or invalid: %v", err)
	}
	return spec
}

func storeCRDStatus(t *testing.T, clusters dynamic.ResourceInterface, raw []byte, name string) map[string]any {
	t.Helper()
	var obj unstructured.Unstructured
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatal(err)
	}
	obj.SetName(name)
	obj.SetNamespace("default")
	created, err := clusters.Create(t.Context(), &obj, metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict})
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := unstructured.NestedMap(created.Object, "status"); err != nil || found {
		t.Fatalf("expected create to drop status (found=%t, err=%v)", found, err)
	}
	created.Object["status"] = obj.Object["status"]
	if _, err := clusters.UpdateStatus(t.Context(), created, metav1.UpdateOptions{FieldValidation: metav1.FieldValidationStrict}); err != nil {
		t.Fatal(err)
	}
	live, err := clusters.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	status, found, err := unstructured.NestedMap(live.Object, "status")
	if err != nil || !found {
		t.Fatalf("persisted status missing or invalid: %v", err)
	}
	return status
}

func expectCRDField(t *testing.T, spec map[string]any, want any, path ...string) {
	t.Helper()
	got, found, err := unstructured.NestedFieldNoCopy(spec, path...)
	if err != nil || !found || got != want {
		t.Fatalf("%v: got %#v, want %#v (found=%t, err=%v)", path, got, want, found, err)
	}
}
