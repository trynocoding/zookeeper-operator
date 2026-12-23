package build

import (
	"maps"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestLabelValueProducesValidValues(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   string
		want string
	}{
		{name: "trailing hyphen", in: "3.9.7-", want: "3.9.7"},
		{name: "build metadata", in: "3.9.7+build.1", want: "3.9.7-build.1"},
		{name: "leading and trailing dots", in: ".3.9.7.", want: "3.9.7"},
		{name: "all invalid", in: "---", want: ""},
		{name: "truncate and trim", in: strings.Repeat("a", 62) + "-", want: strings.Repeat("a", 62)},
		{name: "long value", in: strings.Repeat("a", 70), want: strings.Repeat("a", 63)},
		{name: "valid value unchanged", in: "3.9.7", want: "3.9.7"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := LabelValue(tt.in)
			if got != tt.want {
				t.Fatalf("LabelValue(%q) = %q, want %q", tt.in, got, tt.want)
			}
			if problems := validation.IsValidLabelValue(got); len(problems) > 0 {
				t.Fatalf("LabelValue(%q) = %q is invalid: %v", tt.in, got, problems)
			}
		})
	}
}

func TestValidateGeneratedNames(t *testing.T) {
	zc := testCluster()
	zc.Name = strings.Repeat("a", MaxClusterNameLength)
	if err := ValidateGeneratedNames(zc); err != nil {
		t.Fatalf("%d-character name rejected: %v", MaxClusterNameLength, err)
	}
	zc.Name = strings.Repeat("a", MaxClusterNameLength+1)
	if err := ValidateGeneratedNames(zc); err == nil {
		t.Fatal("an over-long name must be rejected")
	}
	zc.Name = "zk.example"
	if err := ValidateGeneratedNames(zc); err == nil {
		t.Fatal("a dotted name cannot produce a valid Service name and must be rejected")
	}
}

func TestPodMetadata(t *testing.T) {
	zk := testCluster()
	zk.Labels = map[string]string{"cr-only": "true"}
	zk.Annotations = map[string]string{"cr-only": "true"}
	in := BuildInput{Cluster: zk, Replicas: 3}
	base := BuildStatefulSet(in, "hash")
	const instance = "app.kubernetes.io/instance"
	zk.Spec.PodMetadata.Labels = map[string]string{"team": "data", instance: "other"}
	zk.Spec.PodMetadata.Annotations = map[string]string{
		"example.com/owner": "data", ConfigHashAnnotation: "other", RevisionAnnotation: "other",
	}
	sts := BuildStatefulSet(in, "hash")
	pod := sts.Spec.Template
	if pod.Labels["team"] != "data" || pod.Annotations["example.com/owner"] != "data" ||
		pod.Labels["cr-only"] != "" || pod.Annotations["cr-only"] != "" {
		t.Fatalf("unexpected pod metadata: %v", pod.ObjectMeta)
	}
	if !maps.Equal(sts.Spec.Selector.MatchLabels, SelectorLabels(zk)) || !maps.Equal(sts.Labels, CommonLabels(zk)) {
		t.Fatal("pod labels changed the StatefulSet labels or selector")
	}
	revision := pod.Annotations[RevisionAnnotation]
	if pod.Labels[instance] != zk.Name || pod.Annotations[ConfigHashAnnotation] != "hash" || revision != revisionHash(pod) {
		t.Fatal("custom metadata overrode operator-owned keys")
	}
	zk.Spec.PodMetadata.Labels["team"] = "ops"
	next := BuildStatefulSet(in, "hash").Spec.Template
	if next.Annotations[RevisionAnnotation] == revision {
		t.Fatal("label change did not change revision")
	}
	delete(zk.Spec.PodMetadata.Annotations, "example.com/owner")
	last := BuildStatefulSet(in, "hash").Spec.Template
	if last.Annotations[RevisionAnnotation] == next.Annotations[RevisionAnnotation] {
		t.Fatal("annotation removal did not change revision")
	}
	delete(zk.Spec.PodMetadata.Labels, "team")
	if BuildStatefulSet(in, "hash").Spec.Template.Annotations[RevisionAnnotation] != base.Spec.Template.Annotations[RevisionAnnotation] {
		t.Fatal("ignored keys changed revision")
	}
}
