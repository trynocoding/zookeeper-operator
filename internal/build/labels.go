package build

import (
	"strings"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

// SelectorLabels returns the immutable label set used by Services, the PDB and the
// StatefulSet selector. Never add version labels here.
func SelectorLabels(c *v1alpha1.ZookeeperCluster) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":      "zookeeper",
		"app.kubernetes.io/instance":  c.Name,
		"app.kubernetes.io/component": "server",
	}
}

// CommonLabels returns the labels applied to all resources owned by a cluster.
func CommonLabels(c *v1alpha1.ZookeeperCluster) map[string]string {
	labels := SelectorLabels(c)
	labels["app.kubernetes.io/part-of"] = "zookeeper"
	labels["app.kubernetes.io/managed-by"] = ManagedByValue
	labels["app.kubernetes.io/version"] = LabelValue(c.Spec.Image.Tag)
	labels["zookeeper.operator.io/cluster"] = LabelValue(c.Name)
	return labels
}

const ClusterUIDLabel = "zookeeper.operator.io/cluster-uid"

// VolumeClaimLabels are stable and are not allowed to include version labels because
// volumeClaimTemplates are immutable.
func VolumeClaimLabels(c *v1alpha1.ZookeeperCluster) map[string]string {
	labels := SelectorLabels(c)
	labels["app.kubernetes.io/managed-by"] = ManagedByValue
	return labels
}

// MergeLabels merges maps left to right; later values win.
func MergeLabels(maps ...map[string]string) map[string]string {
	out := make(map[string]string)
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// LabelValue sanitizes an arbitrary string into a valid Kubernetes label value.
// The result is ASCII-only, so truncation cannot split a multi-byte rune.
func LabelValue(value string) string {
	value = strings.TrimSpace(value)
	value = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			return r
		default:
			return '-'
		}
	}, value)
	value = strings.Trim(value, "-_.")
	if len(value) > 63 {
		value = strings.TrimRight(value[:63], "-_.")
	}
	return value
}
