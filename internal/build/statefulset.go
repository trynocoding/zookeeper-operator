package build

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

// BuildStatefulSet uses the planned replica count, which can differ from spec
// during membership changes and while stopped.
func BuildStatefulSet(in BuildInput, configHash string) *appsv1.StatefulSet {
	c := in.Cluster
	labels := CommonLabels(c)
	selector := SelectorLabels(c)
	image := c.Spec.ImageReference()

	podLabels := MergeLabels(c.Spec.PodMetadata.Labels, labels)
	podAnnotations := MergeLabels(c.Spec.PodMetadata.Annotations)

	grace := c.Spec.Scheduling.TerminationGracePeriodSecondsOrDefault()

	volumes, pvcs := storageVolumes(c)
	volumes = append(volumes,
		corev1.Volume{
			Name: ConfigVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(c)},
				},
			},
		},
		corev1.Volume{
			Name: StaticConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: StaticConfigMapName(c, configHash)},
			}},
		},
		corev1.Volume{Name: LogsVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: TmpVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)

	initContainer := corev1.Container{
		Name:            InitContainerName,
		Image:           image,
		ImagePullPolicy: c.Spec.Image.PullPolicy,
		Command:         []string{"/bin/sh", "-c"},
		Args: []string{`set -eu
ordinal="${HOSTNAME##*-}"
case "$ordinal" in
  ''|*[!0-9]*) echo "invalid pod ordinal: $HOSTNAME" >&2; exit 1 ;;
esac
MYID=$((ordinal + 1))
if [ -f /data/myid ]; then
  existing="$(cat /data/myid)"
  if [ "$existing" != "$MYID" ]; then
    echo "data volume myid $existing does not match pod ordinal $MYID; refusing to overwrite" >&2
    exit 1
  fi
fi
printf '%s\n' "$MYID" > /data/myid

# ZooKeeper writes the next/versioned dynamic config next to the *static* config
# file and rewrites the static file's dynamicConfigFile pointer. Keep that directory
# on the data PVC so it survives pod restarts.
#
# A PVC can be reused after a scale-down removed this member. The authoritative
# local config is the file referenced by dynamicConfigFile=, which may be a
# versioned file. If it does not contain our own server id, reset both files from
# the operator-rendered seed (which reflects the current ensemble membership).
mkdir -p /data/conf
RESET=0
ACTIVE_DYN=""
if [ -f /data/conf/zoo.cfg ]; then
  ACTIVE_DYN="$(sed -n 's/^dynamicConfigFile=//p' /data/conf/zoo.cfg | tail -n 1)"
fi
if [ -z "$ACTIVE_DYN" ] || [ ! -f "$ACTIVE_DYN" ]; then
  RESET=1
elif ! grep -q "^server\.${MYID}=" "$ACTIVE_DYN"; then
  RESET=1
fi

SEED=/config/zoo.cfg.dynamic.seed
if [ -f /config/join-id ] && [ "$(cat /config/join-id)" = "$MYID" ]; then
  base="$(cat /config/join-version)"
  local_version="${ACTIVE_DYN##*.}"
  case "$local_version" in
    ''|*[!0123456789abcdefABCDEF]*) local_version=0 ;;
  esac
  if [ "$((0x$local_version))" -le "$((0x$base))" ]; then
    SEED=/config/zoo.cfg.dynamic.join
    RESET=1
  fi
fi
if [ -f /config/recovery-required ] && [ "$(cat /config/recovery-required)" = "true" ] && [ "$RESET" = "1" ]; then
  echo "recovery requires an existing dynamic configuration on the data volume; refusing to bootstrap a new ensemble" >&2
  exit 1
fi
if [ "$RESET" = "1" ]; then
  cp /static-config/zoo.cfg /data/conf/zoo.cfg
  cp "$SEED" /data/zoo.cfg.dynamic
  rm -f /data/conf/zoo.cfg.dynamic.*
elif [ ! -f /data/conf/zoo.cfg ]; then
  cp /static-config/zoo.cfg /data/conf/zoo.cfg
else
  dyn_line="$(grep '^dynamicConfigFile=' /data/conf/zoo.cfg || true)"
  grep -v '^dynamicConfigFile=' /static-config/zoo.cfg > /data/conf/zoo.cfg.new
  if [ -n "$dyn_line" ]; then
    printf '%s\n' "$dyn_line" >> /data/conf/zoo.cfg.new
  fi
  mv /data/conf/zoo.cfg.new /data/conf/zoo.cfg
fi
cp /static-config/logback.xml /data/conf/logback.xml`},
		VolumeMounts: []corev1.VolumeMount{
			{Name: DataVolumeName, MountPath: "/data"},
			{Name: ConfigVolumeName, MountPath: "/config", ReadOnly: true},
			{Name: StaticConfigVolumeName, MountPath: "/static-config", ReadOnly: true},
		},
		SecurityContext: containerSecurityContext(),
	}

	ports := []corev1.ContainerPort{
		{Name: "client", ContainerPort: c.Spec.ClientPort()},
		{Name: "quorum", ContainerPort: v1alpha1.DefaultQuorumPort},
		{Name: "election", ContainerPort: v1alpha1.DefaultElectionPort},
	}
	if c.Spec.Config.AdminServer.IsEnabled() {
		ports = append(ports, corev1.ContainerPort{Name: "admin", ContainerPort: c.Spec.Config.AdminServer.Port})
	}
	if c.Spec.Config.Metrics.IsEnabled() {
		ports = append(ports, corev1.ContainerPort{Name: "metrics", ContainerPort: c.Spec.Config.Metrics.Port})
	}
	zk := corev1.Container{
		Name:            ZookeeperContainerName,
		Image:           image,
		ImagePullPolicy: c.Spec.Image.PullPolicy,
		Args:            []string{"zkServer.sh", "--config", "/data/conf", "start-foreground"},
		Ports:           ports,
		Env: []corev1.EnvVar{
			{Name: "ZOO_CONF_DIR", Value: "/data/conf"},
			{Name: "ZOOCFGDIR", Value: "/data/conf"},
			{Name: "ZOO_DATA_DIR", Value: "/data"},
			{Name: "ZOO_DATA_LOG_DIR", Value: dataLogDir(c)},
			{Name: "ZOO_LOG_DIR", Value: "/logs"},
			{Name: "ZOO_LOG4J_PROP", Value: c.Spec.Observability.Logging.Level + ",CONSOLE"},
			{Name: "SERVER_JVMFLAGS", Value: jvmFlags(c, in.SuperUserDigest)},
		},
		Resources:       c.Spec.Resources,
		SecurityContext: containerSecurityContext(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: DataVolumeName, MountPath: "/data"},
			{Name: LogsVolumeName, MountPath: "/logs"},
			{Name: TmpVolumeName, MountPath: "/tmp"},
		},
	}
	if c.Spec.Storage.TransactionLog != nil {
		zk.VolumeMounts = append(zk.VolumeMounts, corev1.VolumeMount{Name: TransactionLogVolumeName, MountPath: "/datalog"})
	}

	startup, liveness, readiness := probes(c)
	zk.StartupProbe = startup
	zk.LivenessProbe = liveness
	zk.ReadinessProbe = readiness
	if delay := c.Spec.Scheduling.PreStopDelaySecondsOrDefault(); delay > 0 {
		zk.Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{Command: []string{"sleep", fmt.Sprint(delay)}},
		}}
	}
	if c.Spec.ClientAuth != nil {
		volumes = append(volumes, configureClientAuth(in.JAASSecretName, &zk))
		podAnnotations[JAASAdminHashAnnotation] = in.JAASAdminHash
	}
	if c.Spec.ClientTLS != nil {
		volumes = append(volumes, configureClientTLS(in, &initContainer, &zk, readiness)...)
		podAnnotations[ClientTLSCAHashAnnotation] = in.ClientTLSCAHash
	}

	podSpec := corev1.PodSpec{
		TerminationGracePeriodSeconds: &grace,
		AutomountServiceAccountToken:  ptr(false),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:        ptr(true),
			RunAsUser:           ptr[int64](1000),
			RunAsGroup:          ptr[int64](1000),
			FSGroup:             ptr[int64](1000),
			FSGroupChangePolicy: ptr(corev1.FSGroupChangeOnRootMismatch),
			SeccompProfile:      &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		NodeSelector:              c.Spec.Scheduling.NodeSelector,
		Tolerations:               c.Spec.Scheduling.Tolerations,
		Affinity:                  podAffinity(c),
		TopologySpreadConstraints: podSpread(c),
		PriorityClassName:         c.Spec.Scheduling.PriorityClassName,
		ImagePullSecrets:          c.Spec.ImagePullSecrets,
		Containers:                []corev1.Container{zk},
		InitContainers:            []corev1.Container{initContainer},
		Volumes:                   volumes,
	}

	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      podLabels,
			Annotations: podAnnotations,
		},
		Spec: podSpec,
	}
	template.Annotations[ConfigHashAnnotation] = configHash
	revision := revisionHash(template)
	template.Annotations[RevisionAnnotation] = revision

	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      Name(c),
			Namespace: c.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName:         HeadlessServiceName(c),
			Replicas:            ptr(in.Replicas),
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.OnDeleteStatefulSetStrategyType,
			},
			Selector:             &metav1.LabelSelector{MatchLabels: selector},
			Template:             template,
			VolumeClaimTemplates: pvcs,
		},
	}
}

func podSpread(c *v1alpha1.ZookeeperCluster) []corev1.TopologySpreadConstraint {
	constraints := c.Spec.Scheduling.TopologySpreadConstraints
	if c.Spec.Availability.Mode != "ZoneAware" {
		return constraints
	}
	domains := c.Spec.Availability.MinDomains
	if domains == nil {
		domains = ptr(int32(3))
	}
	return append(constraints[:len(constraints):len(constraints)], corev1.TopologySpreadConstraint{
		MaxSkew: 1, MinDomains: domains, TopologyKey: corev1.LabelTopologyZone,
		WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: &metav1.LabelSelector{MatchLabels: SelectorLabels(c)},
	})
}

func podAffinity(c *v1alpha1.ZookeeperCluster) *corev1.Affinity {
	if c.Spec.Availability.Mode == "Strict" || c.Spec.Availability.Mode == "ZoneAware" {
		affinity := c.Spec.Scheduling.Affinity.DeepCopy()
		if affinity == nil {
			affinity = &corev1.Affinity{}
		}
		if affinity.PodAntiAffinity == nil {
			affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
		}
		anti := affinity.PodAntiAffinity
		anti.RequiredDuringSchedulingIgnoredDuringExecution = append(anti.RequiredDuringSchedulingIgnoredDuringExecution, corev1.PodAffinityTerm{
			TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: SelectorLabels(c)},
		})
		return affinity
	}
	if c.Spec.Scheduling.Affinity != nil {
		return c.Spec.Scheduling.Affinity
	}
	return &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
			Weight: 100,
			PodAffinityTerm: corev1.PodAffinityTerm{
				TopologyKey:   corev1.LabelHostname,
				LabelSelector: &metav1.LabelSelector{MatchLabels: SelectorLabels(c)},
			},
		}},
	}}
}

func storageVolumes(c *v1alpha1.ZookeeperCluster) ([]corev1.Volume, []corev1.PersistentVolumeClaim) {
	var volumes []corev1.Volume
	var pvcs []corev1.PersistentVolumeClaim

	add := func(name string, spec v1alpha1.StorageVolumeSpec) {
		if spec.Ephemeral {
			sizeLimit := spec.Size
			volumes = append(volumes, corev1.Volume{
				Name: name,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &sizeLimit},
				},
			})
			return
		}
		accessModes := spec.AccessModes
		if len(accessModes) == 0 {
			accessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		}
		volumeMode := spec.VolumeMode
		if volumeMode == "" {
			volumeMode = corev1.PersistentVolumeFilesystem
		}
		labels := VolumeClaimLabels(c)
		if c.UID != "" {
			labels[ClusterUIDLabel] = string(c.UID)
		}
		pvcs = append(pvcs, corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: labels,
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      accessModes,
				StorageClassName: spec.StorageClassName,
				VolumeMode:       &volumeMode,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: spec.Size},
				},
			},
		})
	}

	add(DataVolumeName, c.Spec.Storage.Data)
	if c.Spec.Storage.TransactionLog != nil {
		add(TransactionLogVolumeName, *c.Spec.Storage.TransactionLog)
	}
	return volumes, pvcs
}

func dataLogDir(c *v1alpha1.ZookeeperCluster) string {
	if c.Spec.Storage.TransactionLog != nil {
		return "/datalog"
	}
	return "/data"
}

func jvmFlags(c *v1alpha1.ZookeeperCluster, superUserDigest string) string {
	heapMiB := int64(1024)
	if c.Spec.JVM.HeapSize != nil {
		heapMiB = c.Spec.JVM.HeapSize.Value() / (1024 * 1024)
	} else if limit, ok := c.Spec.Resources.Limits[corev1.ResourceMemory]; ok {
		heapMiB = limit.Value() * 70 / 100 / (1024 * 1024)
	}
	if heapMiB < 256 {
		heapMiB = 256
	}

	flags := []string{
		fmt.Sprintf("-Xms%dm", heapMiB),
		fmt.Sprintf("-Xmx%dm", heapMiB),
		"-XX:+ExitOnOutOfMemoryError",
	}
	if c.Spec.ClientAuth != nil {
		flags = append(flags, "-Djava.security.auth.login.config="+jaasDir+"/"+JAASConfigKey,
			"-Dzookeeper.superUser="+JAASAdminUser)
	} else if superUserDigest != "" {
		flags = append(flags, "-Dzookeeper.DigestAuthenticationProvider.superDigest="+superUserDigest)
	}
	flags = append(flags, c.Spec.JVM.ExtraOptions...)
	return strings.Join(flags, " ")
}

func probes(c *v1alpha1.ZookeeperCluster) (*corev1.Probe, *corev1.Probe, *corev1.Probe) {
	adminPort := c.Spec.Config.AdminServer.Port
	clientPort := v1alpha1.DefaultClientPort

	var ruok, srvr string
	if c.Spec.Config.AdminServer.IsEnabled() {
		// ZooKeeper 3.8+'s AdminServer returns JSON. Parse the structured field
		// rather than the legacy 4lw "imok"/"Mode:" text.
		ruok = fmt.Sprintf(`curl -fsS http://127.0.0.1:%d/commands/ruok | grep -qE '"error"[[:space:]]*:[[:space:]]*null'`, adminPort)
		srvr = fmt.Sprintf(`curl -fsS http://127.0.0.1:%d/commands/srvr | grep -qE '"server_state"[[:space:]]*:[[:space:]]*"(leader|follower|observer)"'`, adminPort)
	} else {
		ruok = fmt.Sprintf(`printf 'ruok\n' | nc -w 2 127.0.0.1 %d | grep -q imok`, clientPort)
		srvr = fmt.Sprintf(`printf 'srvr\n' | nc -w 2 127.0.0.1 %d | grep -qE "Mode: (leader|follower|observer)"`, clientPort)
	}

	startup := &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", ruok}}},
		InitialDelaySeconds: 5,
		PeriodSeconds:       5,
		TimeoutSeconds:      3,
		FailureThreshold:    60,
	}
	liveness := &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", ruok}}},
		InitialDelaySeconds: 10,
		PeriodSeconds:       10,
		TimeoutSeconds:      3,
		FailureThreshold:    3,
	}
	readiness := &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", srvr}}},
		InitialDelaySeconds: 10,
		PeriodSeconds:       5,
		TimeoutSeconds:      3,
		FailureThreshold:    3,
	}
	return startup, liveness, readiness
}

func containerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		ReadOnlyRootFilesystem:   ptr(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		RunAsNonRoot:             ptr(true),
	}
}

func revisionHash(template corev1.PodTemplateSpec) string {
	clone := template.DeepCopy()
	if clone.Annotations != nil {
		delete(clone.Annotations, RevisionAnnotation)
	}
	data, _ := json.Marshal(clone)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])[:16]
}

func ptr[T any](v T) *T { return &v }
