package build

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

func TestPodPlacementAndPullSecrets(t *testing.T) {
	zk := testCluster()
	zk.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "private-registry"}}
	in := BuildInput{Cluster: zk, Replicas: 3}
	pod := BuildStatefulSet(in, "test").Spec.Template.Spec
	if !reflect.DeepEqual(pod.ImagePullSecrets, zk.Spec.ImagePullSecrets) {
		t.Fatalf("image pull secrets = %v", pod.ImagePullSecrets)
	}
	anti := pod.Affinity.PodAntiAffinity
	if len(anti.RequiredDuringSchedulingIgnoredDuringExecution) != 0 ||
		len(anti.PreferredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatalf("expected one soft anti-affinity rule, got %+v", anti)
	}
	term := anti.PreferredDuringSchedulingIgnoredDuringExecution[0].PodAffinityTerm
	if term.TopologyKey != corev1.LabelHostname || !reflect.DeepEqual(term.LabelSelector.MatchLabels, SelectorLabels(zk)) {
		t.Fatalf("expected same-cluster hostname anti-affinity, got %+v", term)
	}
	zk.Spec.Scheduling.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}}
	if got := BuildStatefulSet(in, "test").Spec.Template.Spec.Affinity; !reflect.DeepEqual(got, zk.Spec.Scheduling.Affinity) {
		t.Fatalf("explicit affinity must replace defaults; got %+v", got)
	}
}

func TestClientTLSBuildSeparatesPublicAndLoopbackListeners(t *testing.T) {
	zk := testCluster()
	zk.Spec.ClientTLS = &v1alpha1.ClientTLSSpec{SecretName: "tls-secret"}
	in := BuildInput{Cluster: zk, Seed: SeedMembers(zk, "cluster.local"), ClusterDomain: "cluster.local", Replicas: 3, ClientTLSCAHash: "trusted-ca", ExternalClient: "example.test:2282"}
	res, err := Build(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, setting := range []string{"clientPortAddress=127.0.0.1", "secureClientPort=2282", "ssl.clientAuth=none", "client.portUnification=false"} {
		if !strings.Contains(res.StaticConfig.Data["zoo.cfg"], setting+"\n") {
			t.Errorf("missing %s", setting)
		}
	}
	if !strings.Contains(res.ConfigMap.Data[DynamicConfigSeedKey], ";127.0.0.1:2181\n") {
		t.Fatal("dynamic seed must pin the plaintext listener to loopback")
	}
	for _, service := range []*corev1.Service{res.ClientService, res.HeadlessService} {
		if service.Spec.Ports[0].Port != v1alpha1.SecureClientPort {
			t.Errorf("%s exposes port %d", service.Name, service.Spec.Ports[0].Port)
		}
	}
	data := res.Discovery.Data
	if data["ZOOKEEPER_TLS"] != "true" || data["ZOOKEEPER_PORT"] != "2282" || data["ZOOKEEPER_EXTERNAL"] != in.ExternalClient || strings.Contains(data["ZOOKEEPER_HOSTS"], "2181") || data["ZOOKEEPER"] != ClientHostname(zk, "cluster.local")+":2282" {
		t.Fatalf("unexpected TLS discovery: %v", data)
	}
	pod := res.StatefulSet.Spec.Template
	if pod.Annotations[ClientTLSCAHashAnnotation] != in.ClientTLSCAHash ||
		!strings.Contains(pod.Spec.Containers[0].ReadinessProbe.Exec.Command[2], "-verify_hostname") ||
		strings.Contains(pod.Spec.Containers[0].LivenessProbe.Exec.Command[2], "s_client") {
		t.Fatal("unexpected TLS Pod annotations or probes")
	}
	if slices.ContainsFunc(pod.Spec.Containers[0].VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == clientTLSSecretVolume }) {
		t.Fatal("only the init container should mount the source Secret")
	}
	before := pod.Annotations[RevisionAnnotation]
	zk.Spec.ClientTLS.SecretName = "renewed-tls-secret"
	after := BuildStatefulSet(in, res.ConfigHash).Spec.Template.Annotations[RevisionAnnotation]
	if before == after {
		t.Fatal("renewing the Secret must produce a new revision")
	}
}

func TestLoadBalancerDiscoveryIsStable(t *testing.T) {
	zk := testCluster()
	zk.Spec.Services.Client.Type = corev1.ServiceTypeLoadBalancer
	svc := clientService(zk)
	svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{
		{IP: "192.0.2.1"}, {Hostname: "Example.test."}, {IP: "2001:db8::1"}, {IP: "192.0.2.1"}, {Hostname: "bad,name"},
	}
	port := zk.Spec.ClientPort()
	want := "192.0.2.1:2181,[2001:db8::1]:2181,example.test:2181"
	in := BuildInput{Cluster: zk, ClusterDomain: "cluster.local"}
	original := discoveryConfigMap(in).Data
	in.ExternalClient = LoadBalancerClientEndpoints(svc, port)
	first := discoveryConfigMap(in).Data
	slices.Reverse(svc.Status.LoadBalancer.Ingress)
	if got := LoadBalancerClientEndpoints(svc, port); got != want || in.ExternalClient != got {
		t.Fatalf("unexpected addresses: %q / %q", in.ExternalClient, got)
	}
	if first["ZOOKEEPER"] != original["ZOOKEEPER"] || first["ZOOKEEPER_DISCOVERY_HASH"] == original["ZOOKEEPER_DISCOVERY_HASH"] {
		t.Fatal("external discovery should change the hash but not the internal connection string")
	}
	if got := LoadBalancerClientEndpoints(svc, v1alpha1.SecureClientPort); got != "" {
		t.Fatalf("published stale port: %s", got)
	}
	svc.Spec.Type = corev1.ServiceTypeNodePort
	if got := LoadBalancerClientEndpoints(svc, port); got != "" {
		t.Fatalf("published NodePort as a LoadBalancer: %s", got)
	}
}

func TestClientNodePort(t *testing.T) {
	zk := testCluster()
	client := &zk.Spec.Services.Client
	client.Type = corev1.ServiceTypeNodePort
	if got := clientService(zk).Spec.Ports[0].NodePort; got != 0 {
		t.Fatalf("automatic allocation requested port %d", got)
	}
	planned := int32(30281)
	client.NodePort = &planned
	for _, tls := range []*v1alpha1.ClientTLSSpec{nil, {SecretName: "tls-secret"}} {
		zk.Spec.ClientTLS = tls
		port := clientService(zk).Spec.Ports[0]
		if port.NodePort != planned || port.Port != zk.Spec.ClientPort() || port.TargetPort.StrVal != "client" {
			t.Fatalf("unexpected client mapping: %+v", port)
		}
	}
	for _, typ := range []corev1.ServiceType{"", corev1.ServiceTypeClusterIP, corev1.ServiceTypeLoadBalancer} {
		client.Type = typ
		if got := clientService(zk).Spec.Ports[0].NodePort; got != 0 {
			t.Errorf("type %q unexpectedly requested port %d", typ, got)
		}
	}
}
