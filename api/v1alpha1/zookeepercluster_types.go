package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// DefaultZookeeperRepository is the default container repository for ZooKeeper.
	DefaultZookeeperRepository = "zookeeper"
	// DefaultZookeeperTag is the default ZooKeeper version. Keep this in sync with the
	// supported version matrix and the e2e suite.
	DefaultZookeeperTag = "3.9.7"

	// DefaultClientPort is the plaintext ZooKeeper client port.
	DefaultClientPort int32 = 2181
	// SecureClientPort is the TLS ZooKeeper client port when clientTLS is configured.
	SecureClientPort int32 = 2282
	// DefaultQuorumPort is the ZooKeeper quorum port inside the pod.
	DefaultQuorumPort int32 = 2888
	// DefaultElectionPort is the ZooKeeper leader election port inside the pod.
	DefaultElectionPort int32 = 3888
	// DefaultAdminPort is the ZooKeeper AdminServer port inside the pod.
	DefaultAdminPort int32 = 8080
	// DefaultMetricsPort is the ZooKeeper Prometheus metrics port inside the pod.
	DefaultMetricsPort int32 = 7000

	// DefaultDataSize is the default size of the data volume.
	DefaultDataSize = "20Gi"

	// DefaultMaxClientCnxns is the default per-client connection limit.
	DefaultMaxClientCnxns int32 = 60
	// DefaultPreStopDelaySeconds gives client Service routes time to converge.
	DefaultPreStopDelaySeconds int64 = 5
	// DefaultTerminationGracePeriodSeconds is the default pod termination grace period.
	DefaultTerminationGracePeriodSeconds int64 = 60
)

// ReclaimPolicy controls what happens to PVCs when the ZookeeperCluster is deleted.
// +kubebuilder:validation:Enum=Retain;Delete
type ReclaimPolicy string

const (
	ReclaimPolicyRetain ReclaimPolicy = "Retain"
	ReclaimPolicyDelete ReclaimPolicy = "Delete"
)

// UpgradeStrategy controls how the operator rolls pods onto a new revision.
// +kubebuilder:validation:Enum=RollingUpdate;Manual
type UpgradeStrategy string

const (
	UpgradeStrategyRollingUpdate UpgradeStrategy = "RollingUpdate"
	UpgradeStrategyManual        UpgradeStrategy = "Manual"
)

// ImageSpec describes the ZooKeeper container image.
type ImageSpec struct {
	// Repository is the container image repository.
	// +kubebuilder:default="zookeeper"
	Repository string `json:"repository,omitempty"`

	// Tag is the container image tag. Prefer an immutable tag; digests are not supported.
	// +kubebuilder:default="3.9.7"
	Tag string `json:"tag,omitempty"`

	// PullPolicy is the image pull policy.
	// +kubebuilder:validation:Enum=Always;Never;IfNotPresent
	// +kubebuilder:default=IfNotPresent
	PullPolicy corev1.PullPolicy `json:"pullPolicy,omitempty"`
}

// AutopurgeSpec controls ZooKeeper's automatic snapshot and transaction log cleanup.
type AutopurgeSpec struct {
	// SnapRetainCount is the number of recent snapshots to retain.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=3
	SnapRetainCount int32 `json:"snapRetainCount,omitempty"`

	// PurgeInterval is how often the purge task runs, as a Go duration (for example "6h").
	// Set to "0" to disable automatic purging.
	// +kubebuilder:default="6h"
	PurgeInterval string `json:"purgeInterval,omitempty"`
}

// AdminServerSpec controls ZooKeeper's AdminServer.
type AdminServerSpec struct {
	// Enabled enables the AdminServer HTTP endpoint. Nil defaults to true.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// Port is the AdminServer HTTP port.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=8080
	Port int32 `json:"port,omitempty"`
}

// IsEnabled reports whether the AdminServer is enabled. The CRD default is true.
func (s AdminServerSpec) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// MetricsSpec controls ZooKeeper's built-in Prometheus metrics provider.
type MetricsSpec struct {
	// Enabled enables the Prometheus metrics provider. Nil defaults to true.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// Port is the metrics HTTP port.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=7000
	Port int32 `json:"port,omitempty"`
}

// IsEnabled reports whether the Prometheus metrics provider is enabled.
func (s MetricsSpec) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// ConfigSpec contains the supported zoo.cfg settings. Reserved keys (dataDir,
// clientPort, server.*, dynamicConfigFile, standaloneEnabled, reconfigEnabled,
// admin.enableServer, admin.serverPort, metricsProvider.*, 4lw.commands.whitelist)
// are managed by the operator and rejected in Extra. Port conflicts and 4lw
// syntax are validated by the admission webhook.
type ConfigSpec struct {
	// TickTime is the basic time unit in milliseconds.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=2000
	TickTime int32 `json:"tickTime,omitempty"`

	// InitLimit is the number of ticks followers may take to connect and sync with a leader.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=10
	InitLimit int32 `json:"initLimit,omitempty"`

	// SyncLimit is the number of ticks a follower may be behind a leader.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=5
	SyncLimit int32 `json:"syncLimit,omitempty"`

	// MaxClientCnxns limits concurrent connections from a single client IP. 0 means unlimited.
	// Nil uses the default of 60.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=60
	MaxClientCnxns *int32 `json:"maxClientCnxns,omitempty"`

	// GlobalOutstandingLimit limits queued client requests across the ensemble.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1000
	GlobalOutstandingLimit int32 `json:"globalOutstandingLimit,omitempty"`

	// SnapCount is the approximate number of transactions between snapshots.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=100000
	SnapCount int64 `json:"snapCount,omitempty"`

	// PreAllocSize is the transaction log pre-allocation size in KiB.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=65536
	PreAllocSize int32 `json:"preAllocSize,omitempty"`

	// Autopurge controls automatic snapshot/log cleanup.
	// +kubebuilder:default={}
	Autopurge AutopurgeSpec `json:"autopurge,omitempty"`

	// AdminServer controls the AdminServer HTTP endpoint.
	// +kubebuilder:default={}
	AdminServer AdminServerSpec `json:"adminServer,omitempty"`

	// Metrics controls the built-in Prometheus metrics provider.
	// +kubebuilder:default={}
	Metrics MetricsSpec `json:"metrics,omitempty"`

	// FourLetterWordWhitelist is the list of enabled 4lw commands. Keep this minimal;
	// use the AdminServer for health and observability.
	// +kubebuilder:default={"ruok","srvr","mntr"}
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=32
	FourLetterWordWhitelist []string `json:"fourLetterWordWhitelist,omitempty"`

	// Extra contains additional zoo.cfg keys. The operator validates ZooKeeper
	// properties syntax and rejects keys it owns (dataDir, clientPort, server.*,
	// group.*, weight.*, and the other rendered properties) in RenderZooCfg.
	// The same check cannot be expressed as a CRD CEL rule within the Kubernetes
	// CEL cost budget because map keys have no maxLength bound.
	// +kubebuilder:validation:MaxProperties=128
	Extra map[string]string `json:"extra,omitempty"`
}

// StorageVolumeSpec describes one ZooKeeper data volume. The volume layout is
// immutable after creation; the admission webhook enforces it on updates.
type StorageVolumeSpec struct {
	// Size is the PVC storage request (grow only) or immutable emptyDir size limit.
	// +kubebuilder:default="20Gi"
	Size resource.Quantity `json:"size,omitempty"`

	// StorageClassName is the StorageClass used for the volume. Nil uses the cluster default.
	StorageClassName *string `json:"storageClassName,omitempty"`

	// AccessModes are the PVC access modes.
	// +kubebuilder:default={"ReadWriteOnce"}
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`

	// VolumeMode is the PVC volume mode.
	// +kubebuilder:validation:Enum=Filesystem
	// +kubebuilder:default=Filesystem
	VolumeMode corev1.PersistentVolumeMode `json:"volumeMode,omitempty"`

	// ReclaimPolicy controls PVC deletion when the cluster is deleted.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	ReclaimPolicy ReclaimPolicy `json:"reclaimPolicy,omitempty"`

	// Ephemeral uses an emptyDir instead of a PVC. Not recommended for production.
	// +kubebuilder:default=false
	Ephemeral bool `json:"ephemeral,omitempty"`
}

// StorageSpec describes the data and optional transaction log volumes.
// Whether a transaction log volume exists is immutable; the admission webhook
// enforces it on updates.
type StorageSpec struct {
	// Data is the volume for snapshots and, unless TransactionLog is set, transaction logs.
	// +kubebuilder:default={}
	Data StorageVolumeSpec `json:"data,omitempty"`

	// TransactionLog is an optional dedicated volume for transaction logs (dataLogDir).
	// Separate disks for transaction logs and snapshots are a ZooKeeper best practice.
	TransactionLog *StorageVolumeSpec `json:"transactionLog,omitempty"`
}

// JVMSpec controls the ZooKeeper JVM. The admission webhook rejects options
// that override operator-managed security properties.
type JVMSpec struct {
	// HeapSize is the Java heap size (for example "1Gi"). If unset, the operator uses
	// roughly 70% of the container memory limit, or 1Gi when no limit is set.
	HeapSize *resource.Quantity `json:"heapSize,omitempty"`

	// ExtraOptions are appended to SERVER_JVMFLAGS.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=1024
	ExtraOptions []string `json:"extraOptions,omitempty"`
}

// AvailabilitySpec controls failure-domain placement for ensemble members.
type AvailabilitySpec struct {
	// Mode defaults to soft host separation. Strict requires distinct hosts.
	// ZoneAware additionally spreads members across zones.
	// +kubebuilder:validation:Enum=Preferred;Strict;ZoneAware
	// +kubebuilder:default=Preferred
	Mode string `json:"mode,omitempty"`

	// MinDomains is the minimum zone count for ZoneAware (default 3).
	// +kubebuilder:validation:Minimum=2
	// +kubebuilder:validation:Maximum=255
	MinDomains *int32 `json:"minDomains,omitempty"`
}

// SchedulingSpec controls pod placement.
type SchedulingSpec struct {
	// NodeSelector restricts the nodes the pods can run on.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to the pods.
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Affinity is applied to the pods.
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// TopologySpreadConstraints spread the ensemble across failure domains.
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`

	// PriorityClassName is the pod priority class.
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// PreStopDelaySeconds delays termination to allow Service routing updates.
	// Set to zero to disable. Must be less than terminationGracePeriodSeconds.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=5
	PreStopDelaySeconds *int64 `json:"preStopDelaySeconds,omitempty"`

	// TerminationGracePeriodSeconds includes the preStop delay and application shutdown.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=60
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
}

// PodMetadata adds labels and annotations to the ZooKeeper pods.
type PodMetadata struct {
	// Labels are merged into the pod labels. Operator-owned label keys win.
	Labels map[string]string `json:"labels,omitempty"`

	// Annotations are merged into the pod annotations.
	Annotations map[string]string `json:"annotations,omitempty"`
}

// LoggingSpec controls the ZooKeeper process log.
type LoggingSpec struct {
	// Level is the root log level (TRACE, DEBUG, INFO, WARN, ERROR).
	// +kubebuilder:validation:Enum=TRACE;DEBUG;INFO;WARN;ERROR
	// +kubebuilder:default=INFO
	Level string `json:"level,omitempty"`

	// Format is the console log format.
	// +kubebuilder:validation:Enum=plain;json
	// +kubebuilder:default=plain
	Format string `json:"format,omitempty"`
}

// MetricsObservabilitySpec controls metrics integrations. The admission webhook
// rejects unimplemented integrations.
type MetricsObservabilitySpec struct {
	// ServiceMonitor creates a Prometheus Operator ServiceMonitor when the CRD is installed.
	// Reserved for the observability milestone; currently defaults to false.
	// +kubebuilder:default=false
	ServiceMonitor bool `json:"serviceMonitor,omitempty"`

	// PrometheusRule creates a PrometheusRule with ZooKeeper alerts when the CRD is installed.
	// +kubebuilder:default=false
	PrometheusRule bool `json:"prometheusRule,omitempty"`
}

// ObservabilitySpec controls metrics and logging.
type ObservabilitySpec struct {
	// Metrics controls metrics integrations.
	// +kubebuilder:default={}
	Metrics MetricsObservabilitySpec `json:"metrics,omitempty"`

	// Logging controls the ZooKeeper process log.
	// +kubebuilder:default={}
	Logging LoggingSpec `json:"logging,omitempty"`
}

// DisruptionBudgetSpec controls the PodDisruptionBudget. When MinAvailable is unset,
// the operator uses quorum(replicas) = floor(replicas/2)+1.
type DisruptionBudgetSpec struct {
	// MinAvailable can raise, but never lower, the operator's quorum-safe disruption floor.
	// +kubebuilder:validation:Minimum=1
	MinAvailable *int32 `json:"minAvailable,omitempty"`
}

// UpgradeSpec controls revision rollouts.
type UpgradeSpec struct {
	// Strategy is RollingUpdate (automatic, leader-last) or Manual (wait for an approval
	// annotation). Defaults to RollingUpdate.
	// +kubebuilder:validation:Enum=RollingUpdate;Manual
	// +kubebuilder:default=RollingUpdate
	Strategy UpgradeStrategy `json:"strategy,omitempty"`
}

// OperationSpec controls reconciliation and runtime state. The admission webhook
// rejects enabling paused and stopped together.
type OperationSpec struct {
	// Paused stops reconciliation and health observation. Only the pause condition is updated.
	// +kubebuilder:default=false
	Paused bool `json:"paused,omitempty"`

	// Stopped scales the StatefulSet to zero while keeping PVCs and discovery.
	// +kubebuilder:default=false
	Stopped bool `json:"stopped,omitempty"`
}

// DiscoverySpec controls the generated discovery ConfigMap.
type DiscoverySpec struct {
	// Enabled creates <name>-discovery with connection details. Nil defaults to true.
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`
}

// IsEnabled reports whether the discovery ConfigMap is enabled.
func (s DiscoverySpec) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// ClientServiceConfig customizes the ZooKeeper client Service.
// +kubebuilder:validation:XValidation:rule="!has(self.nodePort) || (has(self.type) && self.type == 'NodePort')",message="nodePort requires type NodePort"
type ClientServiceConfig struct {
	// Annotations are added to the Service.
	Annotations map[string]string `json:"annotations,omitempty"`

	// Type controls how clients reach ZooKeeper.
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +kubebuilder:default=ClusterIP
	Type corev1.ServiceType `json:"type,omitempty"`

	// NodePort requests a fixed TCP port for type NodePort. Omit for automatic
	// allocation. The cluster enforces its configured range and availability.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	NodePort *int32 `json:"nodePort,omitempty"`
}

// AdminServiceConfig keeps AdminServer internal to the cluster.
type AdminServiceConfig struct {
	// Annotations are added to the Service.
	Annotations map[string]string `json:"annotations,omitempty"`

	// Type must be ClusterIP.
	// +kubebuilder:validation:Enum=ClusterIP
	// +kubebuilder:default=ClusterIP
	Type corev1.ServiceType `json:"type,omitempty"`
}

// ServiceSpec customizes generated Services.
type ServiceSpec struct {
	// Client customizes the client Service.
	// +kubebuilder:default={}
	Client ClientServiceConfig `json:"client,omitempty"`

	// Admin customizes the AdminServer Service.
	// +kubebuilder:default={}
	Admin AdminServiceConfig `json:"admin,omitempty"`
}

// ClientTLSSpec enables server-authenticated TLS for network clients. It does
// not encrypt quorum traffic or require clients to present a certificate.
type ClientTLSSpec struct {
	// SecretName references an immutable TLS Secret in the cluster namespace
	// with tls.crt, tls.key and ca.crt. Use a new name with the same CA to renew.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName"`
}

// ClientAuthSpec enables mandatory username/password SASL authentication for
// ZooKeeper client sessions. It does not authenticate quorum peers.
type ClientAuthSpec struct {
	// UsersSecretName refers to a same-namespace, immutable Secret of type
	// zookeeper.operator.io/jaas-users. Data keys are usernames and their values
	// are passwords. The operator manages the reserved username "super".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	UsersSecretName string `json:"usersSecretName"`
}

// ZookeeperClusterSpec defines the desired state of ZookeeperCluster. Cross-field
// validation is performed by the admission webhook so the CRD stays installable
// on Kubernetes versions without CEL cost-budget support.
type ZookeeperClusterSpec struct {
	// Replicas is the number of ZooKeeper servers. An odd number is strongly recommended.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=255
	// +kubebuilder:default=3
	Replicas int32 `json:"replicas,omitempty"`

	// Image is the ZooKeeper container image.
	// +kubebuilder:default={}
	Image ImageSpec `json:"image,omitempty"`

	// ImagePullSecrets are same-namespace credentials used to pull Pod images.
	// +kubebuilder:validation:MaxItems=32
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// ClientTLS enables TLS on the client endpoint. Its presence is immutable.
	ClientTLS *ClientTLSSpec `json:"clientTLS,omitempty"`

	// ClientAuth requires JAAS/SASL DIGEST-MD5 for all client znode operations.
	// If omitted, client sessions do not require authentication. Its presence is immutable.
	ClientAuth *ClientAuthSpec `json:"clientAuth,omitempty"`

	// Config contains supported zoo.cfg settings.
	// +kubebuilder:default={}
	Config ConfigSpec `json:"config,omitempty"`

	// Storage configures the data and transaction log volumes.
	// +kubebuilder:default={}
	Storage StorageSpec `json:"storage,omitempty"`

	// Resources are the ZooKeeper container resource requirements.
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// JVM controls the ZooKeeper JVM.
	// +kubebuilder:default={}
	JVM JVMSpec `json:"jvm,omitempty"`

	// Availability configures failure-domain constraints.
	// +kubebuilder:default={}
	Availability AvailabilitySpec `json:"availability,omitempty"`

	// Scheduling controls pod placement.
	// +kubebuilder:default={}
	Scheduling SchedulingSpec `json:"scheduling,omitempty"`

	// PodMetadata adds labels and annotations to pods.
	// +kubebuilder:default={}
	PodMetadata PodMetadata `json:"podMetadata,omitempty"`

	// Observability controls metrics and logging.
	// +kubebuilder:default={}
	Observability ObservabilitySpec `json:"observability,omitempty"`

	// DisruptionBudget controls voluntary disruptions.
	// +kubebuilder:default={}
	DisruptionBudget DisruptionBudgetSpec `json:"disruptionBudget,omitempty"`

	// Upgrade controls revision rollouts.
	// +kubebuilder:default={}
	Upgrade UpgradeSpec `json:"upgrade,omitempty"`

	// Operation controls reconciliation and runtime state.
	// +kubebuilder:default={}
	Operation OperationSpec `json:"operation,omitempty"`

	// Discovery controls the generated discovery ConfigMap.
	// +kubebuilder:default={}
	Discovery DiscoverySpec `json:"discovery,omitempty"`

	// Services customizes generated Services.
	// +kubebuilder:default={}
	Services ServiceSpec `json:"services,omitempty"`
}

// MemberRole is the runtime role reported by ZooKeeper.
// +kubebuilder:validation:Enum=Leader;Follower;Observer;Unknown
type MemberRole string

const (
	MemberRoleLeader   MemberRole = "Leader"
	MemberRoleFollower MemberRole = "Follower"
	MemberRoleObserver MemberRole = "Observer"
	MemberRoleUnknown  MemberRole = "Unknown"
)

// MemberStatus describes one ensemble member.
type MemberStatus struct {
	// ID is the ZooKeeper server id (myid).
	ID int32 `json:"id"`

	// PodName is the Kubernetes pod name.
	PodName string `json:"podName"`

	// Role is the ZooKeeper runtime role.
	Role MemberRole `json:"role,omitempty"`

	// Ready reports whether the pod is Ready.
	Ready bool `json:"ready"`

	// Synced reports whether the member has joined the ensemble and is serving.
	Synced bool `json:"synced"`

	// Version is the ZooKeeper image tag reported for the pod.
	Version string `json:"version,omitempty"`
}

// Endpoints contains the stable client-facing endpoints.
type Endpoints struct {
	// Client is the client Service DNS name and port.
	Client string `json:"client,omitempty"`

	// External is a comma-separated list of addresses assigned to the client LoadBalancer.
	External string `json:"external,omitempty"`

	// Headless is the headless Service DNS name.
	Headless string `json:"headless,omitempty"`

	// Admin is the AdminServer Service DNS name and port.
	Admin string `json:"admin,omitempty"`
}

// DiscoveryStatus describes the generated discovery ConfigMap.
type DiscoveryStatus struct {
	// ConfigMapName is the name of the discovery ConfigMap.
	ConfigMapName string `json:"configMapName,omitempty"`

	// Hash changes when the published connection details change.
	Hash string `json:"hash,omitempty"`
}

// OperationType is the kind of long-running operation.
// +kubebuilder:validation:Enum=None;ScaleUp;ScaleDown;Upgrade;Reconfigure
type OperationType string

// OperationPhase is the current phase of a long-running operation.
// +kubebuilder:validation:Enum=None;Planning;Reconfiguring;Scaling;Rolling;WaitingForApproval;Completed;Failed
type OperationPhase string

const (
	OperationTypeNone        OperationType = "None"
	OperationTypeScaleUp     OperationType = "ScaleUp"
	OperationTypeScaleDown   OperationType = "ScaleDown"
	OperationTypeUpgrade     OperationType = "Upgrade"
	OperationTypeReconfigure OperationType = "Reconfigure"

	OperationPhaseNone               OperationPhase = "None"
	OperationPhasePlanning           OperationPhase = "Planning"
	OperationPhaseReconfiguring      OperationPhase = "Reconfiguring"
	OperationPhaseScaling            OperationPhase = "Scaling"
	OperationPhaseRolling            OperationPhase = "Rolling"
	OperationPhaseWaitingForApproval OperationPhase = "WaitingForApproval"
	OperationPhaseCompleted          OperationPhase = "Completed"
	OperationPhaseFailed             OperationPhase = "Failed"
)

// OperationStatus reports the progress of a long-running operation so that it survives
// operator restarts and is visible to users.
type OperationStatus struct {
	// Type is the operation kind.
	Type OperationType `json:"type,omitempty"`

	// Phase is the operation phase.
	Phase OperationPhase `json:"phase,omitempty"`

	// Message is a human-readable explanation.
	Message string `json:"message,omitempty"`

	// Progress is a short progress string such as "2/3".
	Progress string `json:"progress,omitempty"`

	// PlanHash identifies the plan that a Manual upgrade is waiting for.
	PlanHash string `json:"planHash,omitempty"`

	// StartedAt is when the operation started.
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// CompletedAt is when the operation completed or failed.
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// ZookeeperClusterStatus defines the observed state of ZookeeperCluster.
type ZookeeperClusterStatus struct {
	// PendingJoin is the only ordinal-derived member ID allowed to start with a join seed.
	PendingJoin int32 `json:"pendingJoin,omitempty"`

	// RecoveryReplicas and RecoveryVersion identify the committed membership at shutdown.
	RecoveryReplicas int32  `json:"recoveryReplicas,omitempty"`
	RecoveryVersion  string `json:"recoveryVersion,omitempty"`

	// ObservedGeneration is the last generation processed by the controller.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions follow the Kubernetes API conventions.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Members describes the current ensemble membership.
	Members []MemberStatus `json:"members,omitempty"`

	// Leader is the pod name of the current leader.
	Leader string `json:"leader,omitempty"`

	// Quorum is the number of voting members needed to serve requests.
	Quorum int32 `json:"quorum,omitempty"`

	// Replicas is the observed StatefulSet replica count.
	Replicas int32 `json:"replicas,omitempty"`

	// ReadyReplicas is the number of Ready pods.
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// CurrentVersion is the image tag running on the StatefulSet.
	CurrentVersion string `json:"currentVersion,omitempty"`

	// TargetVersion is the image tag being rolled out.
	TargetVersion string `json:"targetVersion,omitempty"`

	// Endpoints contains the stable client-facing endpoints.
	Endpoints Endpoints `json:"endpoints,omitempty"`

	// Discovery describes the generated discovery ConfigMap.
	Discovery DiscoveryStatus `json:"discovery,omitempty"`

	// Operation reports the current or last long-running operation.
	Operation OperationStatus `json:"operation,omitempty"`

	// Selector is the label selector for the pods, used by the scale subresource.
	Selector string `json:"selector,omitempty"`
}

// ZookeeperCluster is the Schema for the zookeeperclusters API.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas,selectorpath=.status.selector
// +kubebuilder:resource:shortName=zk,scope=Namespaced
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`,description="Ready ZooKeeper servers"
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.status.replicas`,description="Desired ZooKeeper servers"
// +kubebuilder:printcolumn:name="Leader",type=string,JSONPath=`.status.leader`,description="Current leader pod"
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.status.currentVersion`,description="Running ZooKeeper version"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ZookeeperCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ZookeeperClusterSpec   `json:"spec,omitempty"`
	Status ZookeeperClusterStatus `json:"status,omitempty"`
}

// ZookeeperClusterList contains a list of ZookeeperCluster.
// +kubebuilder:object:root=true
type ZookeeperClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ZookeeperCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ZookeeperCluster{}, &ZookeeperClusterList{})
}

// ClientPort returns the port exposed to network clients.
func (s *ZookeeperClusterSpec) ClientPort() int32 {
	if s.ClientTLS != nil {
		return SecureClientPort
	}
	return DefaultClientPort
}

// MaxClientCnxnsValue returns the configured per-client connection limit.
func (s ConfigSpec) MaxClientCnxnsValue() int32 {
	if s.MaxClientCnxns == nil {
		return DefaultMaxClientCnxns
	}
	return *s.MaxClientCnxns
}

// PreStopDelaySecondsOrDefault preserves an explicit zero.
func (s SchedulingSpec) PreStopDelaySecondsOrDefault() int64 {
	if s.PreStopDelaySeconds == nil {
		return DefaultPreStopDelaySeconds
	}
	return *s.PreStopDelaySeconds
}

// TerminationGracePeriodSecondsOrDefault uses the default only if the field is unset.
func (s SchedulingSpec) TerminationGracePeriodSecondsOrDefault() int64 {
	if s.TerminationGracePeriodSeconds == nil {
		return DefaultTerminationGracePeriodSeconds
	}
	return *s.TerminationGracePeriodSeconds
}

// Quorum returns the number of voting members required to serve requests.
func Quorum(replicas int32) int32 {
	if replicas <= 0 {
		return 0
	}
	return replicas/2 + 1
}

// Image returns the fully qualified image reference.
func (s *ZookeeperClusterSpec) ImageReference() string {
	return s.Image.Repository + ":" + s.Image.Tag
}
