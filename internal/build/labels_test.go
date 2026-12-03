package build

import (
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
