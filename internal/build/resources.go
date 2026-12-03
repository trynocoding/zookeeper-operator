package build

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

// Resources is the complete desired child-resource set for one ZookeeperCluster.
type Resources struct {
	StatefulSet         *appsv1.StatefulSet
	ConfigMap           *corev1.ConfigMap
	StaticConfig        *corev1.ConfigMap
	Discovery           *corev1.ConfigMap
	HeadlessService     *corev1.Service
	ClientService       *corev1.Service
	AdminService        *corev1.Service
	MetricsService      *corev1.Service
	PodDisruptionBudget *policyv1.PodDisruptionBudget

	ConfigHash string
}

// BuildInput carries the observed ensemble state needed to render a consistent seed.
type BuildInput struct {
	Cluster         *v1alpha1.ZookeeperCluster
	Seed            []ensemble.Member
	ClusterDomain   string
	SuperUserDigest string
	Replicas        int32
	DisruptionFloor int32
}

// Build renders every Kubernetes resource owned by the cluster. It is pure: no client,
// clock or global state is consulted.
func Build(in BuildInput) (*Resources, error) {
	c := in.Cluster
	if err := ValidateGeneratedNames(c); err != nil {
		return nil, err
	}
	if err := ValidateJVMOptions(c.Spec.JVM.ExtraOptions); err != nil {
		return nil, err
	}
	zooCfg, err := RenderZooCfg(c)
	if err != nil {
		return nil, err
	}
	logback := RenderLogback(c.Spec.Observability.Logging.Level, c.Spec.Observability.Logging.Format)
	configHash := ConfigHash(zooCfg, logback)
	seed := RenderDynamicSeed(in.Seed)

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName(c),
			Namespace: c.Namespace,
			Labels:    CommonLabels(c),
		},
		Data: map[string]string{
			"zoo.cfg":            zooCfg,
			"logback.xml":        logback,
			DynamicConfigSeedKey: seed,
		},
	}
	if c.Status.RecoveryReplicas != 0 {
		cm.Data[RecoveryRequiredKey] = "true"
	}

	res := &Resources{
		ConfigMap:           cm,
		StaticConfig:        StaticConfigMap(c, configHash, zooCfg, logback),
		HeadlessService:     headlessService(c),
		ClientService:       clientService(c),
		AdminService:        adminService(c),
		MetricsService:      metricsService(c),
		PodDisruptionBudget: podDisruptionBudget(c, in.DisruptionFloor),
		StatefulSet:         BuildStatefulSet(c, in.Replicas, configHash, in.SuperUserDigest),
		ConfigHash:          configHash,
	}

	if c.Spec.Discovery.IsEnabled() {
		discovery := discoveryConfigMap(c, in.Seed, in.ClusterDomain)
		res.Discovery = discovery
	}
	return res, nil
}

// StaticConfigMap renders only the fields the Operator manages for a pinned config.
func StaticConfigMap(c *v1alpha1.ZookeeperCluster, hash, zooCfg, logback string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: StaticConfigMapName(c, hash), Namespace: c.Namespace, Labels: CommonLabels(c)},
		Immutable:  ptr(true),
		Data:       map[string]string{"zoo.cfg": zooCfg, "logback.xml": logback},
	}
}

func headlessService(c *v1alpha1.ZookeeperCluster) *corev1.Service {
	ports := []corev1.ServicePort{
		{Name: "client", Port: v1alpha1.DefaultClientPort, TargetPort: intstr.FromString("client")},
		{Name: "quorum", Port: v1alpha1.DefaultQuorumPort, TargetPort: intstr.FromString("quorum")},
		{Name: "election", Port: v1alpha1.DefaultElectionPort, TargetPort: intstr.FromString("election")},
	}
	if c.Spec.Config.AdminServer.IsEnabled() {
		ports = append(ports, corev1.ServicePort{Name: "admin", Port: c.Spec.Config.AdminServer.Port, TargetPort: intstr.FromString("admin")})
	}
	if c.Spec.Config.Metrics.IsEnabled() {
		ports = append(ports, corev1.ServicePort{Name: "metrics", Port: c.Spec.Config.Metrics.Port, TargetPort: intstr.FromString("metrics")})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      HeadlessServiceName(c),
			Namespace: c.Namespace,
			Labels:    CommonLabels(c),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 SelectorLabels(c),
			Ports:                    ports,
		},
	}
}

func clientService(c *v1alpha1.ZookeeperCluster) *corev1.Service {
	serviceType := c.Spec.Services.Client.Type
	if serviceType == "" {
		serviceType = corev1.ServiceTypeClusterIP
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        ClientServiceName(c),
			Namespace:   c.Namespace,
			Labels:      CommonLabels(c),
			Annotations: c.Spec.Services.Client.Annotations,
		},
		Spec: corev1.ServiceSpec{
			Type:     serviceType,
			Selector: SelectorLabels(c),
			Ports: []corev1.ServicePort{
				{Name: "client", Port: v1alpha1.DefaultClientPort, TargetPort: intstr.FromString("client")},
			},
		},
	}
}

func adminService(c *v1alpha1.ZookeeperCluster) *corev1.Service {
	// The AdminServer stays cluster-internal regardless of stored specs created
	// before the CRD started enforcing ClusterIP.
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        AdminServiceName(c),
			Namespace:   c.Namespace,
			Labels:      CommonLabels(c),
			Annotations: c.Spec.Services.Admin.Annotations,
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: SelectorLabels(c),
			Ports: []corev1.ServicePort{
				{Name: "admin", Port: c.Spec.Config.AdminServer.Port, TargetPort: intstr.FromString("admin")},
			},
		},
	}
}

func metricsService(c *v1alpha1.ZookeeperCluster) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MetricsServiceName(c),
			Namespace: c.Namespace,
			Labels:    CommonLabels(c),
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: SelectorLabels(c),
			Ports: []corev1.ServicePort{
				{Name: "metrics", Port: c.Spec.Config.Metrics.Port, TargetPort: intstr.FromString("metrics")},
			},
		},
	}
}

func podDisruptionBudget(c *v1alpha1.ZookeeperCluster, floor int32) *policyv1.PodDisruptionBudget {
	minAvailable := floor
	if minAvailable == 0 {
		minAvailable = v1alpha1.Quorum(c.Spec.Replicas)
	}
	// minAvailable is an extra floor, not an override of the observed safety floor.
	if c.Spec.DisruptionBudget.MinAvailable != nil {
		minAvailable = max(minAvailable, *c.Spec.DisruptionBudget.MinAvailable)
	}
	value := intstr.FromInt32(minAvailable)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      c.Name,
			Namespace: c.Namespace,
			Labels:    CommonLabels(c),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable:               &value,
			Selector:                   &metav1.LabelSelector{MatchLabels: SelectorLabels(c)},
			UnhealthyPodEvictionPolicy: ptr(policyv1.IfHealthyBudget),
		},
	}
}

func discoveryConfigMap(c *v1alpha1.ZookeeperCluster, members []ensemble.Member, clusterDomain string) *corev1.ConfigMap {
	hosts := make([]string, 0, len(members))
	sorted := append([]ensemble.Member(nil), members...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	for _, member := range sorted {
		port := member.ClientPort
		if port == 0 {
			port = v1alpha1.DefaultClientPort
		}
		hosts = append(hosts, member.Host+":"+strconv.Itoa(int(port)))
	}
	client := fmt.Sprintf("%s.%s.svc.%s:%d", ClientServiceName(c), c.Namespace, clusterDomain, v1alpha1.DefaultClientPort)

	data := map[string]string{
		"ZOOKEEPER":        client,
		"ZOOKEEPER_HOSTS":  join(hosts),
		"ZOOKEEPER_PORT":   strconv.Itoa(int(v1alpha1.DefaultClientPort)),
		"ZOOKEEPER_TLS":    "false",
		"ZOOKEEPER_CHROOT": "",
	}
	data["ZOOKEEPER_DISCOVERY_HASH"] = discoveryHash(data)

	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DiscoveryConfigMapName(c),
			Namespace: c.Namespace,
			Labels:    CommonLabels(c),
		},
		Data: data,
	}
}

func discoveryHash(data map[string]string) string {
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, key := range keys {
		h.Write([]byte(key))
		h.Write([]byte{0})
		h.Write([]byte(data[key]))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func join(values []string) string {
	out := ""
	for i, value := range values {
		if i > 0 {
			out += ","
		}
		out += value
	}
	return out
}
