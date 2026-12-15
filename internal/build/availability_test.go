package build

import (
	"reflect"
	"testing"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAvailabilityPreservesScheduling(t *testing.T) {
	zk := &v1alpha1.ZookeeperCluster{}
	zk.Name = "zk"
	if len(podAffinity(zk).PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatal("missing preferred default")
	}
	for _, mode := range []string{"Strict", "ZoneAware"} {
		for _, custom := range []bool{false, true} {
			zk.Spec.Availability = v1alpha1.AvailabilitySpec{Mode: mode}
			zk.Spec.Scheduling.Affinity = nil
			backing := []corev1.TopologySpreadConstraint{{TopologyKey: "rack"}, {TopologyKey: "sentinel"}}
			zk.Spec.Scheduling.TopologySpreadConstraints = backing[:1]
			domains := int32(3)
			if custom {
				zk.Spec.Scheduling.Affinity = &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{},
					PodAntiAffinity: &corev1.PodAntiAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution:  []corev1.PodAffinityTerm{{TopologyKey: "rack"}},
						PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 10, PodAffinityTerm: corev1.PodAffinityTerm{TopologyKey: "rack"}}},
					}}
				if mode == "ZoneAware" {
					domains = 5
					zk.Spec.Availability.MinDomains = ptr(domains)
				}
			}
			before := zk.DeepCopy()
			pod := BuildStatefulSet(BuildInput{Cluster: zk, Replicas: 3}, "hash").Spec.Template.Spec
			if !reflect.DeepEqual(zk, before) || backing[1].TopologyKey != "sentinel" {
				t.Fatalf("%s mutated input", mode)
			}
			if pod.Affinity == nil || pod.Affinity.PodAntiAffinity == nil {
				t.Fatalf("%s missing anti-affinity", mode)
			}
			anti := pod.Affinity.PodAntiAffinity
			if !custom && len(anti.PreferredDuringSchedulingIgnoredDuringExecution) != 0 {
				t.Fatalf("%s retained default soft anti-affinity", mode)
			}
			terms := anti.RequiredDuringSchedulingIgnoredDuringExecution
			if custom {
				user := before.Spec.Scheduling.Affinity
				if pod.Affinity.NodeAffinity == nil || len(terms) != 2 || !reflect.DeepEqual(terms[0], user.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]) || !reflect.DeepEqual(anti.PreferredDuringSchedulingIgnoredDuringExecution, user.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) {
					t.Fatalf("user affinity lost: %+v", anti)
				}
				terms = terms[1:]
			}
			if len(terms) != 1 || terms[0].TopologyKey != corev1.LabelHostname || terms[0].LabelSelector == nil || terms[0].LabelSelector.MatchLabels["app.kubernetes.io/instance"] != "zk" {
				t.Fatal(terms)
			}
			racks, zones := 0, 0
			for _, term := range pod.TopologySpreadConstraints {
				switch term.TopologyKey {
				case "rack":
					racks++
				case corev1.LabelTopologyZone:
					zones++
					if !reflect.DeepEqual(term.LabelSelector, &metav1.LabelSelector{MatchLabels: SelectorLabels(zk)}) {
						t.Fatalf("zone selector does not target this cluster: %+v", term.LabelSelector)
					}
					if term.MinDomains == nil || *term.MinDomains != domains || term.WhenUnsatisfiable != corev1.DoNotSchedule || term.MaxSkew != 1 {
						t.Fatal(term)
					}
				default:
					t.Fatal(term)
				}
			}
			if racks != 1 || (mode == "Strict" && zones != 0) || (mode == "ZoneAware" && zones != 1) {
				t.Fatalf("%s: %v", mode, pod.TopologySpreadConstraints)
			}
		}
	}
}

func TestPreferredRestoresUserScheduling(t *testing.T) {
	zk := &v1alpha1.ZookeeperCluster{}
	zk.Name = "zk"
	zk.Spec.Scheduling.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
		TopologyKey: "rack", MaxSkew: 2, WhenUnsatisfiable: corev1.ScheduleAnyway,
	}}
	zk.Spec.Scheduling.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}}
	want := zk.DeepCopy().Spec.Scheduling
	in := BuildInput{Cluster: zk, Replicas: 3}
	zk.Spec.Availability.Mode = "ZoneAware"
	BuildStatefulSet(in, "hash")
	zk.Spec.Availability.Mode = "Preferred"
	pod := BuildStatefulSet(in, "hash").Spec.Template.Spec
	if !reflect.DeepEqual(pod.Affinity, want.Affinity) || !reflect.DeepEqual(pod.TopologySpreadConstraints, want.TopologySpreadConstraints) {
		t.Fatalf("expected only user scheduling after reverting to Preferred, got %+v, %+v", pod.Affinity, pod.TopologySpreadConstraints)
	}
}
