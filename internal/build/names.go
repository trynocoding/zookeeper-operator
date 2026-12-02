package build

import (
	"strconv"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

const (
	// FieldManager is the server-side apply field manager used for every operator write.
	FieldManager = "zookeeper-operator"

	// RevisionAnnotation is set on pods and the StatefulSet template. A pod whose
	// annotation differs from the desired template is rolled by the planner.
	RevisionAnnotation = "zookeeper.operator.io/revision"

	// ConfigHashAnnotation exposes the static config hash for debugging.
	ConfigHashAnnotation = "zookeeper.operator.io/config-hash"

	// ApproveUpgradeAnnotation approves a manual upgrade plan.
	ApproveUpgradeAnnotation = "zookeeper.operator.io/approve-upgrade"

	// Finalizer keeps the CR around until PVC cleanup policy has been applied.
	Finalizer = "zookeeper.operator.io/finalizer"

	// ManagedByLabel is used for orphan pruning.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	// ManagedByValue is the operator name.
	ManagedByValue = "zookeeper-operator"

	// DataVolumeName is the snapshot/data volume.
	DataVolumeName = "data"
	// TransactionLogVolumeName is the optional dataLogDir volume.
	TransactionLogVolumeName = "datalog"
	// ConfigVolumeName is the read-only config volume.
	ConfigVolumeName = "config"
	// LogsVolumeName is the writable log volume.
	LogsVolumeName = "logs"
	// TmpVolumeName is a writable /tmp volume.
	TmpVolumeName = "tmp"

	// ZookeeperContainerName is the main container name.
	ZookeeperContainerName = "zookeeper"
	// InitContainerName prepares myid and the dynamic config seed.
	InitContainerName = "init-config"

	// DynamicConfigSeedKey is the ConfigMap key holding the initial dynamic membership.
	DynamicConfigSeedKey = "zoo.cfg.dynamic.seed"
	JoinSeedKey          = "zoo.cfg.dynamic.join"
	JoinIDKey            = "join-id"
	JoinVersionKey       = "join-version"
)

// Name returns the StatefulSet name (and the cluster's base name).
func Name(c *v1alpha1.ZookeeperCluster) string { return c.Name }

// HeadlessServiceName returns the headless Service name.
func HeadlessServiceName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-headless" }

// ClientServiceName returns the client Service name.
func ClientServiceName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-client" }

// AdminServiceName returns the AdminServer Service name.
func AdminServiceName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-admin" }

// MetricsServiceName returns the metrics Service name.
func MetricsServiceName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-metrics" }

// ConfigMapName returns the config ConfigMap name.
func ConfigMapName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-config" }

func StaticConfigMapName(c *v1alpha1.ZookeeperCluster, hash string) string {
	return c.Name + "-config-" + hash
}

const StaticConfigVolumeName = "static-config"

// DiscoveryConfigMapName returns the discovery ConfigMap name.
func DiscoveryConfigMapName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-discovery" }

// SuperUserSecretName returns the managed superuser Secret name.
func SuperUserSecretName(c *v1alpha1.ZookeeperCluster) string { return c.Name + "-superuser" }

// PodName returns the pod name for a zero-based ordinal.
func PodName(c *v1alpha1.ZookeeperCluster, ordinal int32) string {
	return c.Name + "-" + strconv.Itoa(int(ordinal))
}
