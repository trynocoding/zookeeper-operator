package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/time/rate"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

const path = "/api/v1/namespaces/default/zookeeperclusters/zk/configs"

func request(t *testing.T, h http.Handler, url, user, pass string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("GET", url, nil)
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func testCredentials() (credentials, error) { return credentials{"console", "pw"}, nil }

func TestBasicAuthAndScopeBeforeReads(t *testing.T) {
	h := newRouter(nil, "default", testCredentials)
	for _, tc := range []struct {
		url, user, pass string
		code            int
	}{
		{path, "", "", 401}, {path, "console", "bad", 401}, {path, "wrong", "pw", 401},
		{strings.Replace(path, "default", "other", 1), "console", "pw", 403},
		{strings.Replace(path, "/zk/", "/INVALID/", 1), "console", "pw", 400},
		{strings.Replace(path, "/zk/", "/zk-/", 1), "console", "pw", 400},
	} {
		w := request(t, h, tc.url, tc.user, tc.pass)
		if w.Code != tc.code || w.Header().Get("Cache-Control") != "no-store" || (tc.code == 401 && w.Header().Get("WWW-Authenticate") == "") {
			t.Fatalf("unexpected response %v", w)
		}
	}
}

func handler(t *testing.T, objects ...client.Object) http.Handler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	return newRouter(reader, "default", testCredentials)
}

func TestConfigsDuringRollout(t *testing.T) {
	zk := &v1alpha1.ZookeeperCluster{Namespace: "default", Name: "zk", UID: "cluster"}
	if w := request(t, handler(t), path, "console", "pw"); w.Code != 404 {
		t.Fatal(w)
	}
	if w := request(t, handler(t, zk), path, "console", "pw"); w.Code != 200 || !strings.Contains(w.Body.String(), `"instances":[]`) {
		t.Fatal(w)
	}
	owner := func(uid types.UID) []metav1.OwnerReference {
		return []metav1.OwnerReference{{UID: uid, Controller: new(true)}}
	}
	sts := &appsv1.StatefulSet{Namespace: "default", Name: "zk", UID: "sts", OwnerReferences: owner(zk.UID)}
	objects := []client.Object{zk, sts}
	for _, ordinal := range []int32{10, 2, 1, 0, 3, 4, 5, 6} {
		cfg := "old"
		if ordinal == 0 {
			cfg = "new"
		}
		if ordinal >= 3 && ordinal <= 6 {
			cfg = build.PodName(zk, ordinal) + "-private"
		}
		hash := build.ConfigHash(cfg, "xml")
		cm := build.StaticConfigMap(zk, hash, cfg, "xml")
		cm.OwnerReferences = owner(zk.UID)
		cm.Data["other"] = "private"
		pod := &corev1.Pod{
			Namespace:       zk.Namespace,
			Name:            build.PodName(zk, ordinal),
			Labels:          build.SelectorLabels(zk),
			OwnerReferences: owner(sts.UID),
			Annotations:     map[string]string{build.ConfigHashAnnotation: hash}}
		volume := corev1.Volume{Name: build.StaticConfigVolumeName,
			ConfigMap: &corev1.ConfigMapVolumeSource{Name: cm.Name}}
		pod.Spec.Volumes = []corev1.Volume{volume}
		switch ordinal {
		case 2:
			pod.OwnerReferences = owner("other")
		case 3:
			cm.OwnerReferences = owner("other")
		case 4:
			cm.Data["zoo.cfg"] = "private"
		case 5:
			volume.ConfigMap.Name = "other"
		}
		// Pods 1 and 2 share the old revision with 10. Pod 6 has a missing ConfigMap.
		if ordinal != 1 && ordinal != 2 && ordinal != 6 {
			objects = append(objects, cm)
		}
		objects = append(objects, pod)
	}
	w := request(t, handler(t, objects...), path, "console", "pw")
	var result response
	if w.Code != 200 || strings.Contains(w.Body.String(), "private") || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Configs) != 2 || len(result.Instances) != 7 {
		t.Fatal(w.Body.String())
	}
	for i, want := range []string{"new", "old", "", "", "", "", "old"} {
		item := result.Instances[i]
		if result.Configs[item.ConfigHash].ZooCfg != want || (want == "") != (item.Error == "ConfigUnavailable") {
			t.Fatal(item)
		}
	}
	if result.Instances[6].MyID != 11 {
		t.Fatal(result.Instances)
	}
}

func TestCredentialRotationFailsClosed(t *testing.T) {
	dir := t.TempDir()
	h := newRouter(nil, "default", func() (credentials, error) { return readCredentials(dir) })
	check := func(password string, code int) {
		t.Helper()
		w := request(t, h, "/unknown", "console", password)
		var problem struct {
			Title, Detail string
			Status        int
		}
		if w.Code != code || w.Header().Get("Content-Type") != "application/problem+json" || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Status != code || problem.Title != http.StatusText(code) || problem.Detail == "" {
			t.Fatalf("expected %d, got %v", code, w)
		}
	}
	write := func(key, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, key), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check("pw", 503)
	write("username", "console")
	for _, pass := range []string{"", "pw\n", "pw\x7f", "pw\u0085"} {
		write("password", pass)
		check(pass, 503)
	}
	write("password", "pw")
	check("pw", 404)
	write("password", "new:pw")
	check("pw", 401)
	check("new:pw", 404)
	write("username", "invalid:user")
	check("pw", 503)
}

func TestMethodAndRateLimit(t *testing.T) {
	req := httptest.NewRequest("POST", path, nil)
	req.SetBasicAuth("console", "pw")
	w := httptest.NewRecorder()
	newRouter(nil, "default", testCredentials).ServeHTTP(w, req)
	if w.Code != 405 || w.Header().Get("Allow") != "GET" {
		t.Fatal(w)
	}
	router := protect(rate.NewLimiter(0, 0), http.NotFoundHandler())
	w = request(t, router, path, "", "")
	if w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatal(w)
	}
}

func TestConsoleHTTPSRouting(t *testing.T) {
	srv := httptest.NewTLSServer(handler(t, &v1alpha1.ZookeeperCluster{Namespace: "default", Name: "zk"}))
	defer srv.Close()
	client := srv.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for _, tc := range []struct {
		method, route string
		auth          bool
		code          int
	}{
		{"GET", path, true, 200},
		{"GET", path + "/", false, 401},
		{"GET", path + "/", true, 404},
		{"GET", "/unknown", true, 404},
		{"GET", "//api/v1", true, 404},
		{"HEAD", path, true, 405},
		{"POST", path, false, 401},
		{"POST", path, true, 405},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.route, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.auth {
			req.SetBasicAuth("console", "pw")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.code || res.Header.Get("Cache-Control") != "no-store" || tc.code >= 400 && res.Header.Get("Content-Type") != "application/problem+json" {
			t.Fatalf("%s %s: got %d %v", tc.method, tc.route, res.StatusCode, res.Header)
		}
	}
}
