package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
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

type resourceEndpoint struct {
	key  string
	gvr  schema.GroupVersionResource
	kind string
}

var resourceEndpoints = []resourceEndpoint{
	{"dynamic", schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "ConfigMap"},
	{"static_config", schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "ConfigMap"},
	{"discovery", schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "ConfigMap"},
	{"headless_service", schema.GroupVersionResource{Version: "v1", Resource: "services"}, "Service"},
	{"client_service", schema.GroupVersionResource{Version: "v1", Resource: "services"}, "Service"},
	{"admin_service", schema.GroupVersionResource{Version: "v1", Resource: "services"}, "Service"},
	{"metrics_service", schema.GroupVersionResource{Version: "v1", Resource: "services"}, "Service"},
	{"pdb", schema.GroupVersionResource{Group: "policy", Version: "v1", Resource: "poddisruptionbudgets"}, "PodDisruptionBudget"},
	{"stateful_set", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "statefulsets"}, "StatefulSet"},
}

func TestResourceAPIServer(t *testing.T) {
	goOracle, rustOracle := os.Getenv("ZK_RENDER_GO_ORACLE"), os.Getenv("ZK_RENDER_RUST_ORACLE")
	if goOracle == "" && rustOracle == "" {
		t.Skip("use differential-test.sh envtest-resources")
	}
	if goOracle == "" || rustOracle == "" {
		t.Fatal("both render oracles are required")
	}
	fixtures := readOracleFixtures(t, os.Getenv("ZK_RENDER_FIXTURE"))
	useExisting := false
	env := &envtest.Environment{
		UseExistingCluster:    &useExisting,
		BinaryAssetsDirectory: os.Getenv("KUBEBUILDER_ASSETS"),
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

	for _, tc := range []struct {
		id          string
		claims      int
		discovery   bool
		deniedClaim bool
	}{
		{id: "admitted-defaults", claims: 1, discovery: true},
		{id: "dual-pvc", claims: 2, discovery: true},
		{id: "dual-ephemeral-no-discovery"},
		{id: "tls-sasl-load-balancer", claims: 1, discovery: true},
		{id: "zero-pvc", claims: 1, discovery: true, deniedClaim: true},
	} {
		t.Run(tc.id, func(t *testing.T) {
			item, ok := fixtures[tc.id]
			if !ok {
				t.Fatalf("missing fixture %s", tc.id)
			}
			goRender := renderResourceFixture(t, item, goOracle, "run")
			rustRender := renderResourceFixture(t, item, rustOracle)
			goNS := makeNamespace(t, cli, "go-"+tc.id)
			rustNS := makeNamespace(t, cli, "rust-"+tc.id)
			for _, endpoint := range resourceEndpoints {
				t.Run(endpoint.key, func(t *testing.T) {
					goObj := resourceObject(t, goRender, endpoint)
					rustObj := resourceObject(t, rustRender, endpoint)
					if endpoint.key == "discovery" && !tc.discovery {
						if goObj != nil || rustObj != nil {
							t.Fatal("disabled discovery must render null")
						}
						return
					}
					if goObj == nil || rustObj == nil {
						t.Fatal("missing resource")
					}
					if endpoint.key == "stateful_set" {
						// Envtest has no StatefulSet controller. Create each
						// rendered PVC spec explicitly as well as the StatefulSet.
						goClaims := claimObjects(t, goObj, tc.claims)
						rustClaims := claimObjects(t, rustObj, tc.claims)
						pvc := resourceEndpoint{"pvc", schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}, "PersistentVolumeClaim"}
						for i := range goClaims {
							compareStoredResource(t, cli, pvc, goClaims[i], rustClaims[i], goNS, rustNS, tc.deniedClaim)
						}
					}
					compareStoredResource(t, cli, endpoint, goObj, rustObj, goNS, rustNS,
						tc.deniedClaim && endpoint.key == "stateful_set")
				})
			}
		})
	}
}

func renderResourceFixture(t *testing.T, item fixture, oracle string, args ...string) map[string]json.RawMessage {
	t.Helper()
	item.Want = nil
	request, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), oracle, args...)
	cmd.Stdin = bytes.NewReader(append(request, '\n'))
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("oracle %s: %v", oracle, err)
	}
	var response struct {
		ID     string                     `json:"id"`
		Result map[string]json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(output, &response); err != nil || response.ID != item.ID || response.Result["error"] != nil {
		t.Fatalf("invalid oracle response %s: %v", output, err)
	}
	return response.Result
}

func makeNamespace(t *testing.T, cli dynamic.Interface, name string) string {
	t.Helper()
	ns := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": name},
	}}
	live, err := cli.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).
		Create(t.Context(), ns, metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict})
	if err != nil || live.GetName() != name {
		t.Fatalf("namespace %s: %v", name, err)
	}
	return name
}

func resourceObject(t *testing.T, rendered map[string]json.RawMessage, endpoint resourceEndpoint) *unstructured.Unstructured {
	t.Helper()
	raw, exists := rendered[endpoint.key]
	if !exists {
		t.Fatalf("renderer omitted resource slot %s", endpoint.key)
	}
	if bytes.Equal(raw, []byte("null")) {
		return nil
	}
	var object unstructured.Unstructured
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	if object.GetKind() != endpoint.kind || object.GetAPIVersion() != endpoint.gvr.GroupVersion().String() ||
		object.GetNamespace() != "parity" || object.GetName() == "" {
		t.Fatalf("unexpected rendered resource identity: %s", raw)
	}
	return &object
}

func claimObjects(t *testing.T, sts *unstructured.Unstructured, count int) []*unstructured.Unstructured {
	t.Helper()
	templates, found, err := unstructured.NestedSlice(sts.Object, "spec", "volumeClaimTemplates")
	if err != nil || len(templates) != count || found != (count != 0) {
		t.Fatalf("expected %d PVC templates, found=%v, templates=%v, err=%v", count, found, templates, err)
	}
	claims := make([]*unstructured.Unstructured, 0, count)
	for _, template := range templates {
		fields, ok := template.(map[string]any)
		if !ok {
			t.Fatalf("invalid PVC template %#v", template)
		}
		pvc := &unstructured.Unstructured{Object: fields}
		pvc.SetAPIVersion("v1")
		pvc.SetKind("PersistentVolumeClaim")
		pvc.SetName(fmt.Sprintf("%s-%s-0", pvc.GetName(), sts.GetName()))
		claims = append(claims, pvc)
	}
	return claims
}

func compareStoredResource(t *testing.T, cli dynamic.Interface, endpoint resourceEndpoint,
	goObj, rustObj *unstructured.Unstructured, goNS, rustNS string, denied bool,
) {
	t.Helper()
	goLive, goCauses := createAndReadResource(t, cli, endpoint, goObj, goNS, denied)
	rustLive, rustCauses := createAndReadResource(t, cli, endpoint, rustObj, rustNS, denied)
	if denied {
		if !reflect.DeepEqual(goCauses, rustCauses) {
			t.Fatalf("validation mismatch\nGo   %#v\nRust %#v", goCauses, rustCauses)
		}
		return
	}

	// Read-back proves the API stored the same fields. Generated values are
	// checked against the CREATE response and normalized between namespaces.
	normalizeStoredResource(t, goLive, endpoint)
	normalizeStoredResource(t, rustLive, endpoint)
	if !reflect.DeepEqual(goLive.Object, rustLive.Object) {
		t.Fatalf("API read-back mismatch\nGo   %#v\nRust %#v", goLive.Object, rustLive.Object)
	}
}

func createAndReadResource(t *testing.T, cli dynamic.Interface, endpoint resourceEndpoint,
	obj *unstructured.Unstructured, namespace string, denied bool,
) (*unstructured.Unstructured, []metav1.StatusCause) {
	t.Helper()
	obj.SetNamespace(namespace)
	api := cli.Resource(endpoint.gvr).Namespace(namespace)
	created, err := api.Create(t.Context(), obj, metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict})
	if denied {
		var status *apierrors.StatusError
		if !errors.As(err, &status) || status.ErrStatus.Code != 422 || status.ErrStatus.Reason != metav1.StatusReasonInvalid || status.ErrStatus.Details == nil {
			t.Fatalf("%s expected a structured 422 Invalid, got %v", endpoint.key, err)
		}
		field := "spec.resources[storage]"
		if endpoint.key == "stateful_set" {
			field = "spec.volumeClaimTemplates[0].spec.resources[storage]"
		}
		for _, cause := range status.ErrStatus.Details.Causes {
			if cause.Field == field && cause.Type == metav1.CauseTypeFieldValueInvalid {
				if _, err := api.Get(t.Context(), obj.GetName(), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("rejected %s exists after create: %v", endpoint.key, err)
				}
				return nil, status.ErrStatus.Details.Causes
			}
		}
		t.Fatalf("%s missing invalid storage cause %q in %#v", endpoint.key, field, status.ErrStatus.Details.Causes)
	}
	if err != nil {
		t.Fatalf("%s CREATE: %v", endpoint.key, err)
	}
	live, err := api.Get(t.Context(), obj.GetName(), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("%s GET: %v", endpoint.key, err)
	}
	if live.GetName() != obj.GetName() || live.GetNamespace() != namespace || live.GetUID() == "" ||
		live.GetResourceVersion() == "" || live.GetCreationTimestamp().Time.IsZero() ||
		!reflect.DeepEqual(created.Object, live.Object) {
		t.Fatalf("%s wrong identity or CREATE/GET mismatch\ncreate %#v\nget %#v", endpoint.key, created.Object, live.Object)
	}
	return live, nil
}

func normalizeStoredResource(t *testing.T, live *unstructured.Unstructured, endpoint resourceEndpoint) {
	t.Helper()
	live.SetNamespace("")
	live.SetUID("")
	live.SetResourceVersion("")
	live.SetCreationTimestamp(metav1.Time{})
	// managedFields is API-generated and includes a per-request time.
	live.SetManagedFields(nil)
	if endpoint.kind != "Service" {
		return
	}
	ip, found, err := unstructured.NestedString(live.Object, "spec", "clusterIP")
	ips, ipsFound, ipsErr := unstructured.NestedStringSlice(live.Object, "spec", "clusterIPs")
	if err != nil || ipsErr != nil || !found || !ipsFound || ip == "" || len(ips) != 1 || ips[0] != ip {
		t.Fatalf("%s invalid API allocation clusterIP=%q clusterIPs=%v (%v, %v)", endpoint.key, ip, ips, err, ipsErr)
	}
	if endpoint.key == "headless_service" {
		if ip != "None" {
			t.Fatalf("expected headless address, got %q", ip)
		}
		return
	}
	if ip == "None" {
		t.Fatalf("%s expected an allocated cluster IP", endpoint.key)
	}
	unstructured.RemoveNestedField(live.Object, "spec", "clusterIP")
	unstructured.RemoveNestedField(live.Object, "spec", "clusterIPs")
	serviceType, _, _ := unstructured.NestedString(live.Object, "spec", "type")
	if serviceType == "LoadBalancer" || serviceType == "NodePort" {
		ports, _, err := unstructured.NestedSlice(live.Object, "spec", "ports")
		if err != nil || len(ports) != 1 {
			t.Fatalf("%s invalid persisted ports: %v, %v", endpoint.key, ports, err)
		}
		port, ok := ports[0].(map[string]any)
		if !ok {
			t.Fatalf("invalid persisted Service port %#v", ports[0])
		}
		nodePort, _, err := unstructured.NestedInt64(port, "nodePort")
		if err != nil || nodePort <= 0 {
			t.Fatalf("%s expected allocated nodePort, got %v (%v)", endpoint.key, port, err)
		}
		delete(port, "nodePort")
		if err := unstructured.SetNestedSlice(live.Object, ports, "spec", "ports"); err != nil {
			t.Fatal(err)
		}
	}
}
