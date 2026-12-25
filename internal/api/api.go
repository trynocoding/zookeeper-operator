// Package api exposes read-only Console endpoints on the manager's HTTPS listener.
package api

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	urlpath "path"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

const prefix = "/api/v1/"

type server struct {
	reader    client.Reader
	namespace string
}

func newRouter(reader client.Reader, namespace string, load func() (credentials, error)) http.Handler {
	s := server{reader, namespace}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { fail(w, 404, "resource not found") })
	mux.HandleFunc(prefix+"namespaces/{namespace}/zookeeperclusters/{name}/configs", s.configs)
	return protect(rate.NewLimiter(20, 40), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !basicAuth(w, r, load) {
			return
		}
		// Reject non-canonical paths before ServeMux can redirect them.
		if urlpath.Clean(r.URL.Path) != r.URL.Path {
			fail(w, 404, "resource not found")
			return
		}
		mux.ServeHTTP(w, r)
	}))
}

// One budget per replica, independent of untrusted forwarded client headers.
func protect(limiter *rate.Limiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !limiter.Allow() {
			w.Header().Set("Retry-After", "1")
			fail(w, http.StatusTooManyRequests, "retry later")
			return
		}
		defer func() {
			if recover() != nil {
				log.FromContext(r.Context()).Error(nil, "Console API handler panic")
				fail(w, http.StatusInternalServerError, "request failed")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// RFC 9457 uses about:blank as the default problem type.
func fail(w http.ResponseWriter, status int, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"title": http.StatusText(status), "status": status, "detail": detail})
}

type instance struct {
	PodName    string `json:"podName"`
	MyID       int64  `json:"myid"`
	ConfigHash string `json:"configHash,omitempty"`
	Error      string `json:"error,omitempty"`
}

type files struct {
	ZooCfg  string `json:"zoo.cfg"`
	Logback string `json:"logback.xml"`
}

type response struct {
	Namespace string           `json:"namespace"`
	Name      string           `json:"name"`
	Instances []instance       `json:"instances"`
	Configs   map[string]files `json:"configs"`
}

func (s server) configs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		fail(w, 405, "method not allowed")
		return
	}
	key := client.ObjectKey{Namespace: r.PathValue("namespace"), Name: r.PathValue("name")}
	zk := &v1alpha1.ZookeeperCluster{Name: key.Name, Namespace: key.Namespace}
	if len(validation.IsDNS1123Label(key.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(key.Name)) != 0 ||
		build.ValidateGeneratedNames(zk) != nil {
		fail(w, 400, "invalid namespace or cluster name")
		return
	}
	if key.Namespace != s.namespace {
		fail(w, 403, "namespace outside operator scope")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	err := s.reader.Get(ctx, key, zk)
	if apierrors.IsNotFound(err) {
		fail(w, 404, "ZookeeperCluster not found")
		return
	}
	if err == nil {
		result, readErr := s.snapshot(ctx, zk)
		if readErr == nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(result)
			return
		}
		err = readErr
	}
	log.FromContext(ctx).Error(err, "Console API read failed", "cluster", key)
	fail(w, 503, "could not read instance configurations")
}

func (s server) snapshot(ctx context.Context, zk *v1alpha1.ZookeeperCluster) (response, error) {
	result := response{Namespace: zk.Namespace, Name: zk.Name, Instances: []instance{}, Configs: map[string]files{}}
	var sts appsv1.StatefulSet
	err := s.reader.Get(ctx, client.ObjectKeyFromObject(zk), &sts)
	if apierrors.IsNotFound(err) || (err == nil && !metav1.IsControlledBy(&sts, zk)) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	var pods corev1.PodList
	if err := s.reader.List(ctx, &pods, client.InNamespace(zk.Namespace), client.MatchingLabels(build.SelectorLabels(zk))); err != nil {
		return result, err
	}
	checked := make(map[string]bool)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !metav1.IsControlledBy(pod, &sts) {
			continue
		}
		ordinal, err := strconv.ParseInt(strings.TrimPrefix(pod.Name, sts.Name+"-"), 10, 32)
		if err != nil || ordinal < 0 || pod.Name != build.PodName(zk, int32(ordinal)) {
			continue
		}
		item := instance{PodName: pod.Name, MyID: ordinal + 1}
		hash := pinnedHash(zk, pod)
		if hash != "" && !checked[hash] {
			checked[hash] = true
			cfg, ok, err := s.readFiles(ctx, zk, hash)
			if err != nil {
				return result, err
			}
			if ok {
				result.Configs[hash] = cfg
			}
		}
		if _, ok := result.Configs[hash]; ok {
			item.ConfigHash = hash
		} else {
			item.Error = "ConfigUnavailable"
		}
		result.Instances = append(result.Instances, item)
	}
	slices.SortFunc(result.Instances, func(a, b instance) int { return cmp.Compare(a.MyID, b.MyID) })
	return result, nil
}

// A rolling update may leave several pinned revisions in the same ensemble.
func pinnedHash(zk *v1alpha1.ZookeeperCluster, pod *corev1.Pod) string {
	hash := pod.Annotations[build.ConfigHashAnnotation]
	name := build.StaticConfigMapName(zk, hash)
	if len(hash) != 16 || len(validation.IsDNS1123Subdomain(name)) > 0 {
		return ""
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == build.StaticConfigVolumeName && v.ConfigMap != nil && v.ConfigMap.Name == name {
			return hash
		}
	}
	return ""
}

func (s server) readFiles(ctx context.Context, zk *v1alpha1.ZookeeperCluster, hash string) (files, bool, error) {
	var cm corev1.ConfigMap
	key := client.ObjectKey{Namespace: zk.Namespace, Name: build.StaticConfigMapName(zk, hash)}
	if err := s.reader.Get(ctx, key, &cm); err != nil {
		return files{}, false, client.IgnoreNotFound(err)
	}
	cfg, hasCfg := cm.Data["zoo.cfg"]
	xml, hasXML := cm.Data["logback.xml"]
	if !metav1.IsControlledBy(&cm, zk) || !hasCfg || !hasXML || build.ConfigHash(cfg, xml) != hash {
		return files{}, false, nil
	}
	return files{cfg, xml}, true, nil
}
