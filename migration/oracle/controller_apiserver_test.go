package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientconfig "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	kubejson "sigs.k8s.io/json"
)

func TestControllerCheckpointAPIServer(t *testing.T) {
	goOracle := os.Getenv("ZK_CONTROLLER_GO_ORACLE")
	rustOracle := os.Getenv("ZK_CONTROLLER_RUST_ORACLE")
	fixturePath := os.Getenv("ZK_CONTROLLER_FIXTURE")
	if goOracle == "" && rustOracle == "" {
		t.Skip("use differential-test.sh envtest-controller")
	}
	if goOracle == "" || rustOracle == "" || fixturePath == "" {
		t.Fatal("both controller oracles and a fixture are required")
	}
	fixtures := readOracleFixtures(t, fixturePath)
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
	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	clusters := client.Resource(schema.GroupVersionResource{
		Group: "zookeeper.operator.io", Version: "v1alpha1", Resource: "zookeeperclusters",
	}).Namespace("default")
	for _, id := range []string{
		"checkpoint-save-join-patches-before-workload",
		"checkpoint-clear-committed-join",
		"checkpoint-save-stop-quorum",
		"checkpoint-clear-recovery",
	} {
		t.Run(id, func(t *testing.T) {
			item, ok := fixtures[id]
			if !ok {
				t.Fatalf("fixture %q is missing", id)
			}
			goStatus := checkCheckpoint(t, clusters, item, goOracle, "go-"+id, "run")
			rustStatus := checkCheckpoint(t, clusters, item, rustOracle, "rust-"+id)
			if !reflect.DeepEqual(goStatus, rustStatus) {
				t.Fatalf("persisted status differs\nGo   %#v\nRust %#v", goStatus, rustStatus)
			}
		})
	}
	t.Run("rust-kubernetes-adapter", func(t *testing.T) {
		runRustKubernetesAdapter(t, cfg)
	})
}

func runRustKubernetesAdapter(t *testing.T, cfg *rest.Config) {
	t.Helper()
	binary := os.Getenv("ZK_KUBERNETES_PROBE")
	if binary == "" {
		t.Fatal("Rust Kubernetes adapter probe is required")
	}
	config := clientconfig.Config{
		Clusters: map[string]*clientconfig.Cluster{
			"envtest": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData},
		},
		AuthInfos: map[string]*clientconfig.AuthInfo{
			"envtest": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData},
		},
		Contexts: map[string]*clientconfig.Context{
			"envtest": {Cluster: "envtest", AuthInfo: "envtest"},
		},
		CurrentContext: "envtest",
	}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(config, path); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+path)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("Rust Kubernetes adapter probe failed: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}

func checkCheckpoint(t *testing.T, client dynamic.ResourceInterface, item fixture, oracle, apiName string, args ...string) map[string]any {
	t.Helper()
	ctx := context.Background()

	// The fixture keeps its ZooKeeper identities. Only the API object name and
	// resourceVersion in the separate environment are allocated independently.
	var request map[string]json.RawMessage
	if err := json.Unmarshal(item.Input, &request); err != nil {
		t.Fatal(err)
	}
	var obj unstructured.Unstructured
	if err := kubejson.UnmarshalCaseSensitivePreserveInts(request["cluster"], &obj.Object); err != nil {
		t.Fatal(err)
	}
	before, _, err := unstructured.NestedMap(obj.Object, "status")
	if err != nil {
		t.Fatal(err)
	}
	obj.SetName(apiName)
	obj.SetUID("")
	obj.SetResourceVersion("")
	obj.SetGeneration(0)
	obj.SetAPIVersion("zookeeper.operator.io/v1alpha1")
	obj.SetKind("ZookeeperCluster")
	created, err := client.Create(ctx, &obj, metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict})
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(created.Object, before, "status"); err != nil {
		t.Fatal(err)
	}
	created, err = client.UpdateStatus(ctx, created, metav1.UpdateOptions{FieldValidation: metav1.FieldValidationStrict})
	if err != nil {
		t.Fatal(err)
	}

	stale := checkpointPatch(t, item, oracle, created.GetResourceVersion(), args...)
	concurrent, err := client.Patch(ctx, apiName, types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"parity.example/writer":"other"}}}`), metav1.PatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if concurrent.GetResourceVersion() == created.GetResourceVersion() {
		t.Fatal("concurrent write did not allocate a new resourceVersion")
	}
	_, err = client.Patch(ctx, apiName, types.MergePatchType, stale, metav1.PatchOptions{}, "status")
	apiErr, ok := err.(*apierrors.StatusError)
	if !ok || apiErr.Status().Reason != metav1.StatusReasonConflict || apiErr.Status().Code != 409 {
		t.Fatalf("stale write should produce HTTP 409 Conflict, got %v", err)
	}
	current, err := client.Get(ctx, apiName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	priorStatus, _, err := unstructured.NestedMap(created.Object, "status")
	if err != nil {
		t.Fatal(err)
	}
	liveStatus, _, err := unstructured.NestedMap(current.Object, "status")
	if err != nil || !reflect.DeepEqual(liveStatus, priorStatus) || current.GetResourceVersion() != concurrent.GetResourceVersion() {
		t.Fatalf("stale patch changed persisted state or version: %#v, %v", liveStatus, err)
	}
	fresh := checkpointPatch(t, item, oracle, current.GetResourceVersion(), args...)
	updated, err := client.Patch(ctx, apiName, types.MergePatchType, fresh,
		metav1.PatchOptions{FieldValidation: metav1.FieldValidationStrict}, "status")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := client.Get(ctx, apiName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	newStatus, _, err := unstructured.NestedMap(stored.Object, "status")
	if err != nil {
		t.Fatal(err)
	}
	if stored.GetResourceVersion() != updated.GetResourceVersion() || stored.GetResourceVersion() == current.GetResourceVersion() ||
		stored.GetAnnotations()["parity.example/writer"] != "other" || reflect.DeepEqual(priorStatus, newStatus) {
		t.Fatalf("fresh patch failed to persist checkpoint or disturbed concurrent metadata: %#v", stored.Object)
	}
	var recorded struct {
		Writes []struct {
			Patch struct {
				Status map[string]json.RawMessage `json:"status"`
			} `json:"patch"`
		} `json:"writes"`
	}
	if err := json.Unmarshal(item.Want, &recorded); err != nil {
		t.Fatal(err)
	}
	for k, v := range recorded.Writes[0].Patch.Status {
		if bytes.Equal(v, []byte("null")) {
			if _, exists := newStatus[k]; exists {
				t.Fatalf("%s should be absent after checkpoint clear", k)
			}
			continue
		}
		got, err := json.Marshal(newStatus[k])
		if err != nil || !bytes.Equal(got, v) {
			t.Fatalf("persisted %s=%s, want %s (%v)", k, got, v, err)
		}
	}
	t.Logf("%s stale patch returned 409, fresh patch committed from the new resourceVersion", apiName)
	return newStatus
}

func checkpointPatch(t *testing.T, item fixture, oracle, resourceVersion string, args ...string) json.RawMessage {
	t.Helper()
	var request map[string]json.RawMessage
	if err := json.Unmarshal(item.Input, &request); err != nil {
		t.Fatal(err)
	}
	var cluster unstructured.Unstructured
	if err := kubejson.UnmarshalCaseSensitivePreserveInts(request["cluster"], &cluster.Object); err != nil {
		t.Fatal(err)
	}
	cluster.SetResourceVersion(resourceVersion)
	raw, err := cluster.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	request["cluster"] = raw
	item.Input, err = json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	item.Want = nil
	raw, err = json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(oracle, args...)
	cmd.Stdin = bytes.NewReader(append(raw, '\n'))
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("oracle failed: %v", err)
	}
	var response struct {
		ID     string `json:"id"`
		Result struct {
			Writes []struct {
				Action string          `json:"action"`
				Patch  json.RawMessage `json:"patch"`
			} `json:"writes"`
		} `json:"result"`
	}
	if err := json.Unmarshal(output, &response); err != nil {
		t.Fatal(err)
	}
	if response.ID != item.ID || len(response.Result.Writes) != 1 || response.Result.Writes[0].Action != "status" {
		t.Fatalf("expected one checkpoint write, got %s", output)
	}
	patch := response.Result.Writes[0].Patch
	var lock metav1.PartialObjectMetadata
	if err := json.Unmarshal(patch, &lock); err != nil || lock.GetResourceVersion() != resourceVersion {
		t.Fatalf("patch did not preserve the observed resourceVersion: %s (%v)", patch, err)
	}
	return patch
}
