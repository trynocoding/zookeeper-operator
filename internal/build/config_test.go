package build

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func testCluster() *v1alpha1.ZookeeperCluster {
	return &v1alpha1.ZookeeperCluster{
		Name: "zk", Namespace: "default", UID: "test-uid",
		Spec: v1alpha1.ZookeeperClusterSpec{
			Replicas: 3,
			Image: v1alpha1.ImageSpec{
				Repository: "zookeeper",
				Tag:        "3.9.7",
				PullPolicy: corev1.PullIfNotPresent,
			},
			Config: v1alpha1.ConfigSpec{
				TickTime:                2000,
				InitLimit:               10,
				SyncLimit:               5,
				MaxClientCnxns:          new(int32(60)),
				GlobalOutstandingLimit:  1000,
				SnapCount:               100000,
				PreAllocSize:            65536,
				Autopurge:               v1alpha1.AutopurgeSpec{SnapRetainCount: 3, PurgeInterval: "6h"},
				AdminServer:             v1alpha1.AdminServerSpec{Enabled: new(true), Port: 8080},
				Metrics:                 v1alpha1.MetricsSpec{Enabled: new(true), Port: 7000},
				FourLetterWordWhitelist: []string{"ruok", "srvr", "mntr"},
			},
			Storage: v1alpha1.StorageSpec{
				Data: v1alpha1.StorageVolumeSpec{
					Size:          resource.MustParse("5Gi"),
					ReclaimPolicy: v1alpha1.ReclaimPolicyRetain,
				},
			},
			Observability: v1alpha1.ObservabilitySpec{Logging: v1alpha1.LoggingSpec{Level: "INFO", Format: "plain"}},
			Discovery:     v1alpha1.DiscoverySpec{Enabled: new(true)},
			Upgrade:       v1alpha1.UpgradeSpec{Strategy: v1alpha1.UpgradeStrategyRollingUpdate},
		},
	}
}

func TestRenderZooCfg(t *testing.T) {
	cfg, err := RenderZooCfg(testCluster())
	if err != nil {
		t.Fatalf("RenderZooCfg: %v", err)
	}
	for _, want := range []string{
		"dataDir=/data",
		"clientPort=2181",
		"dynamicConfigFile=/data/zoo.cfg.dynamic",
		"reconfigEnabled=true",
		"standaloneEnabled=false",
		"admin.enableServer=true",
		"admin.serverPort=8080",
		"metricsProvider.httpPort=7000",
		"4lw.commands.whitelist=ruok,srvr,mntr",
		"autopurge.purgeInterval=6",
	} {
		if !strings.Contains(cfg, want) {
			t.Errorf("zoo.cfg missing %q:\n%s", want, cfg)
		}
	}
}

func TestRenderZooCfgRejectsReservedExtra(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.Extra = map[string]string{"dataDir": "/somewhere"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected reserved key to be rejected")
	}
	zc.Spec.Config.Extra = map[string]string{"skipACL": "yes"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected skipACL to be rejected")
	}
	zc.Spec.Config.Extra = map[string]string{"DigestAuthenticationProvider.superDigest": "super:override"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected a superuser digest override to be rejected")
	}
	for _, key := range []string{"sslQuorum", "sslQuorumReloadCertFiles", "admin.serverAddress", "admin.portUnification"} {
		zc.Spec.Config.Extra = map[string]string{key: "true"}
		if _, err := RenderZooCfg(zc); err == nil {
			t.Fatalf("expected %s to be rejected", key)
		}
	}
}

func TestRenderZooCfgRejectsTrimmedReservedExtra(t *testing.T) {
	// ZooKeeper keeps these characters when it loads zoo.cfg, then strips them
	// with String.trim() before turning an unknown key into a system property.
	for _, key := range []string{
		"superUser\v", "sessionRequireClientSASLAuth\v", "allowSaslFailedClients\x1f", "skipACL\x00",
		"\x1fskipACL", "admin\v.port", "superUser\v.secondary", " clientPortAddress",
	} {
		zc := testCluster()
		zc.Spec.Config.Extra = map[string]string{key: "true"}
		if cfg, err := RenderZooCfg(zc); err == nil || strings.Contains(cfg, key) {
			t.Errorf("config.extra key %q reached zoo.cfg: %v", key, err)
		}
	}
	zc := testCluster()
	zc.Spec.Config.Extra = map[string]string{"extendedTypesEnabled": "true"}
	if cfg, err := RenderZooCfg(zc); err != nil || !strings.Contains(cfg, "\nextendedTypesEnabled=true\n") {
		t.Fatalf("an ordinary setting was rejected or dropped: %v", err)
	}
}

func TestRenderZooCfgRejectsWhitelistInjection(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.FourLetterWordWhitelist = []string{"ruok", "srvr", "mntr\nadmin.enableServer=false"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected a whitelist entry with whitespace to be rejected")
	}
}

func TestBuildRejectsOperatorOwnedJVMOverrides(t *testing.T) {
	for _, option := range []string{
		"-Dzookeeper.skipACL=yes",
		"-Dzookeeper.clientPortAddress=0.0.0.0",
		"-Dzookeeper.secureClientPortAddress=127.0.0.1",
		"-Dzookeeper.client.portUnification=true",
		"-Dzookeeper.admin.portUnification=true",
		"-Dzookeeper.sslQuorum=true",
		"-Dzookeeper.SSLQuorumReloadCertFiles=true",
	} {
		zc := testCluster()
		zc.Spec.JVM.ExtraOptions = []string{option}
		_, err := Build(BuildInput{Cluster: zc, Seed: SeedMembers(zc, "cluster.local"), ClusterDomain: "cluster.local", Replicas: 3})
		if err == nil || !strings.Contains(err.Error(), "must not override operator-managed properties") {
			t.Fatalf("Build with %s: got %v, want operator-managed property rejection", option, err)
		}
	}
}

func TestBuildRejectsWhitespaceJVMOverride(t *testing.T) {
	zc := testCluster()
	zc.Spec.JVM.ExtraOptions = []string{"-Dfoo=1 -Dzookeeper.skipACL=yes"}
	_, err := Build(BuildInput{Cluster: zc, Seed: SeedMembers(zc, "cluster.local"), ClusterDomain: "cluster.local", Replicas: 3})
	if err == nil {
		t.Fatal("an embedded protected option must be rejected")
	}
	if strings.Contains(err.Error(), "skipACL") {
		t.Fatalf("error leaked the option value: %v", err)
	}
}

func TestValidateJVMOptionsRejectsSuperDigestWithoutValue(t *testing.T) {
	if err := ValidateJVMOptions([]string{"-Dzookeeper.DigestAuthenticationProvider.superDigest"}); err == nil {
		t.Fatal("the superDigest property must be rejected with or without a value")
	}
}

func TestBuildWritesRecoveryRequiredKey(t *testing.T) {
	zc := testCluster()
	zc.Status.RecoveryReplicas = 3
	res, err := Build(BuildInput{Cluster: zc, Seed: SeedMembers(zc, "cluster.local"), ClusterDomain: "cluster.local", Replicas: 3})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if res.ConfigMap.Data[RecoveryRequiredKey] != "true" {
		t.Fatalf("recovery key = %q, want true", res.ConfigMap.Data[RecoveryRequiredKey])
	}
	script := res.StatefulSet.Spec.Template.Spec.InitContainers[0].Args[0]
	if !strings.Contains(script, "recovery requires an existing dynamic configuration") {
		t.Fatal("init script is missing the recovery bootstrap guard")
	}
	if !strings.Contains(script, "refusing to overwrite") {
		t.Fatal("init script is missing the myid mismatch guard")
	}
}

func TestBuildRejectsLongClusterName(t *testing.T) {
	zc := testCluster()
	zc.Name = strings.Repeat("a", MaxClusterNameLength+1)
	if _, err := Build(BuildInput{Cluster: zc, Seed: SeedMembers(zc, "cluster.local"), ClusterDomain: "cluster.local", Replicas: 3}); err == nil {
		t.Fatal("a name that cannot produce a valid Service name must be rejected")
	}
}

func TestRenderZooCfgPurgeInterval(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.Autopurge.PurgeInterval = "90m"
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected non-whole-hour purge interval to be rejected")
	}
	zc.Spec.Config.Autopurge.PurgeInterval = "0"
	cfg, err := RenderZooCfg(zc)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(cfg, "autopurge.purgeInterval=0") {
		t.Fatalf("purge interval 0 missing:\n%s", cfg)
	}
}

func TestRenderDynamicSeedSorted(t *testing.T) {
	seed := RenderDynamicSeed([]ensemble.Member{
		{ID: 3, Host: "zk-2"},
		{ID: 1, Host: "zk-0"},
		{ID: 2, Host: "zk-1"},
	})
	lines := strings.Split(strings.TrimSpace(seed), "\n")
	if len(lines) != 3 || !strings.HasPrefix(lines[0], "server.1=") || !strings.HasPrefix(lines[2], "server.3=") {
		t.Fatalf("unexpected seed:\n%s", seed)
	}
	if !strings.Contains(lines[0], ";2181") {
		t.Fatalf("seed missing client port: %s", lines[0])
	}
}

func TestConfigHashChanges(t *testing.T) {
	a := ConfigHash("tickTime=2000\n", "<logback/>")
	b := ConfigHash("tickTime=3000\n", "<logback/>")
	if a == b {
		t.Fatal("config hash should change when config changes")
	}
	if a != ConfigHash("tickTime=2000\n", "<logback/>") {
		t.Fatal("config hash should be deterministic")
	}
}

func TestBuildStatefulSet(t *testing.T) {
	zc := testCluster()
	zc.UID = "cluster-uid"
	seed := SeedMembers(zc, "cluster.local")
	res, err := Build(BuildInput{
		Cluster:         zc,
		Seed:            seed,
		ClusterDomain:   "cluster.local",
		SuperUserDigest: "super:abc",
		Replicas:        3,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	sts := res.StatefulSet
	if sts.Spec.PodManagementPolicy != "Parallel" {
		t.Errorf("pod management policy = %s, want Parallel", sts.Spec.PodManagementPolicy)
	}
	if sts.Spec.UpdateStrategy.Type != "OnDelete" {
		t.Errorf("update strategy = %s, want OnDelete", sts.Spec.UpdateStrategy.Type)
	}
	if len(sts.Spec.VolumeClaimTemplates) != 1 {
		t.Fatalf("volume claim templates = %d, want 1", len(sts.Spec.VolumeClaimTemplates))
	}
	if got := sts.Spec.VolumeClaimTemplates[0].Labels[ClusterUIDLabel]; got != string(zc.UID) {
		t.Errorf("claim template cluster UID = %q, want %q", got, zc.UID)
	}
	if data := res.ConfigMap.Data; len(data) != 1 || data[DynamicConfigSeedKey] != RenderDynamicSeed(seed) {
		t.Errorf("mutable ConfigMap must only contain the dynamic seed at bootstrap: %v", data)
	}
	if static := res.StaticConfig; static == nil || static.Immutable == nil || !*static.Immutable ||
		static.Data["zoo.cfg"] == "" || static.Data["logback.xml"] == "" {
		t.Errorf("missing pinned static configuration: %+v", static)
	}
	if sts.Spec.Template.Annotations[RevisionAnnotation] == "" ||
		sts.Spec.Template.Annotations[ConfigHashAnnotation] != res.ConfigHash {
		t.Errorf("revision/config annotations missing: %v", sts.Spec.Template.Annotations)
	}

	zk := sts.Spec.Template.Spec.Containers[0]
	if len(zk.Args) != 4 || zk.Args[2] != "/data/conf" {
		t.Errorf("unexpected args: %v", zk.Args)
	}
	if !strings.Contains(zk.ReadinessProbe.Exec.Command[2], "server_state") {
		t.Errorf("readiness probe does not read AdminServer JSON: %v", zk.ReadinessProbe.Exec.Command)
	}
	if !strings.Contains(sts.Spec.Template.Spec.InitContainers[0].Args[0], "/data/conf") {
		t.Errorf("init container does not prepare a writable config dir")
	}

	if res.PodDisruptionBudget.Spec.MinAvailable.IntValue() != 2 {
		t.Errorf("PDB minAvailable = %d, want 2", res.PodDisruptionBudget.Spec.MinAvailable.IntValue())
	}
	if res.Discovery == nil || res.Discovery.Data["ZOOKEEPER"] == "" {
		t.Errorf("discovery ConfigMap not built")
	}
	if res.Discovery.Data["ZOOKEEPER_DISCOVERY_HASH"] == "" {
		t.Errorf("discovery hash missing")
	}
}

func TestBuildAdvertisesOnlyEnabledPorts(t *testing.T) {
	for _, tc := range []struct {
		name           string
		admin, metrics bool
	}{
		{"only admin", true, false},
		{"only metrics", false, true},
		{"both disabled", false, false},
		{"both enabled", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			zc := testCluster()
			zc.Spec.Config.AdminServer.Enabled = new(tc.admin)
			zc.Spec.Config.Metrics.Enabled = new(tc.metrics)
			// A disabled port can overlap an enabled port or a fixed ZooKeeper port.
			if !tc.admin {
				zc.Spec.Config.AdminServer.Port = v1alpha1.DefaultClientPort
			}
			if !tc.metrics {
				zc.Spec.Config.Metrics.Port = zc.Spec.Config.AdminServer.Port
			}
			res, err := Build(BuildInput{Cluster: zc, Replicas: 3})
			if err != nil {
				t.Fatal(err)
			}
			services := map[string]int32{}
			for _, p := range res.HeadlessService.Spec.Ports {
				services[p.Name] = p.Port
			}
			containers := map[string]int32{}
			for _, p := range res.StatefulSet.Spec.Template.Spec.Containers[0].Ports {
				containers[p.Name] = p.ContainerPort
			}
			for name, want := range map[string]int32{
				"client": v1alpha1.DefaultClientPort, "quorum": v1alpha1.DefaultQuorumPort,
				"election": v1alpha1.DefaultElectionPort,
			} {
				if services[name] != want || containers[name] != want {
					t.Errorf("fixed port %s not advertised: service=%v, pod=%v", name, services, containers)
				}
			}
			for name, enabled := range map[string]bool{"admin": tc.admin, "metrics": tc.metrics} {
				_, serviceHas := services[name]
				_, podHas := containers[name]
				if serviceHas != enabled || podHas != enabled {
					t.Errorf("%s enabled=%t but headless and template advertised it: %t, %t", name, enabled, serviceHas, podHas)
				}
			}
		})
	}
}

func TestUserDisruptionBudgetOnlyRaisesSafetyFloor(t *testing.T) {
	zc := testCluster()
	zc.Spec.Replicas = 5
	for _, tc := range []struct{ user, observed, want int32 }{
		{2, 0, 3}, {2, 4, 4}, {5, 4, 5},
	} {
		zc.Spec.DisruptionBudget.MinAvailable = new(tc.user)
		if got := PodDisruptionBudget(zc, tc.observed).Spec.MinAvailable.IntVal; got != tc.want {
			t.Errorf("user=%d observed=%d: got %d, want %d", tc.user, tc.observed, got, tc.want)
		}
	}
}

func TestBuildEphemeralStorage(t *testing.T) {
	zc := testCluster()
	zc.Spec.Storage.Data.Ephemeral = true
	res, err := Build(BuildInput{
		Cluster:       zc,
		Seed:          SeedMembers(zc, "cluster.local"),
		ClusterDomain: "cluster.local",
		Replicas:      3,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(res.StatefulSet.Spec.VolumeClaimTemplates) != 0 {
		t.Fatalf("ephemeral cluster should not have PVC templates")
	}
	found := false
	for _, volume := range res.StatefulSet.Spec.Template.Spec.Volumes {
		if volume.Name == DataVolumeName && volume.EmptyDir != nil {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected data emptyDir volume")
	}
}

func TestRenderZooCfgRejectsServerKey(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.Extra = map[string]string{"server.4": "zk-3:2888:3888"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected server.* key to be rejected")
	}
}

func TestAdminServerDisabledRequires4lw(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.AdminServer.Enabled = new(false)
	zc.Spec.Config.FourLetterWordWhitelist = []string{"ruok"}
	if _, err := RenderZooCfg(zc); err == nil {
		t.Fatal("expected missing srvr whitelist to be rejected")
	}
	zc.Spec.Config.FourLetterWordWhitelist = []string{"ruok", "srvr"}
	if _, err := RenderZooCfg(zc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNilOptionalFieldsUseDefaults(t *testing.T) {
	zc := testCluster()
	zc.Spec.Config.AdminServer.Enabled = nil
	zc.Spec.Config.Metrics.Enabled = nil
	zc.Spec.Config.MaxClientCnxns = nil
	zc.Spec.Discovery.Enabled = nil
	zc.Spec.Scheduling.TerminationGracePeriodSeconds = nil

	cfg, err := RenderZooCfg(zc)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"admin.enableServer=true", "maxClientCnxns=60", "metricsProvider.httpPort=7000"} {
		if !strings.Contains(cfg, want) {
			t.Errorf("zoo.cfg missing %q", want)
		}
	}

	res, err := Build(BuildInput{
		Cluster:       zc,
		Seed:          SeedMembers(zc, "cluster.local"),
		ClusterDomain: "cluster.local",
		Replicas:      3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := *res.StatefulSet.Spec.Template.Spec.TerminationGracePeriodSeconds; got != 60 {
		t.Errorf("terminationGracePeriodSeconds = %d, want 60", got)
	}
	if res.Discovery == nil {
		t.Error("discovery should be enabled by default")
	}
}

func TestBuildRejectsForceSyncOverrides(t *testing.T) {
	for _, key := range []string{"forceSync", "FORCESYNC"} {
		c := testCluster()
		c.Spec.Config.Extra = map[string]string{key: "no"}
		if _, err := Build(BuildInput{Cluster: c}); err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Errorf("config.extra.%s: %v", key, err)
		}
		c.Spec.Config.Extra = nil
		c.Spec.JVM.ExtraOptions = []string{"-Dzookeeper." + key + "=no"}
		if _, err := Build(BuildInput{Cluster: c}); err == nil || !strings.Contains(err.Error(), "jvm.extraOptions") {
			t.Errorf("JVM override %s: %v", key, err)
		}
	}
}

func TestPreStopBudget(t *testing.T) {
	seconds := func(n int64) *int64 { return &n }
	for _, tc := range []struct {
		name         string
		delay, grace *int64
		want         string
		wantGrace    int64
	}{
		{"default", nil, nil, "5", 60},
		{"disabled", seconds(0), seconds(1), "", 1},
		{"custom", seconds(10), nil, "10", 60},
		{"negative", seconds(-1), nil, "", 0},
		{"no shutdown budget", seconds(60), nil, "", 0},
		{"default exceeds grace", nil, seconds(4), "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testCluster()
			c.Spec.Scheduling = v1alpha1.SchedulingSpec{PreStopDelaySeconds: tc.delay, TerminationGracePeriodSeconds: tc.grace}
			res, err := Build(BuildInput{Cluster: c, Replicas: 3})
			if tc.wantGrace == 0 {
				if err == nil || !strings.Contains(err.Error(), "preStopDelaySeconds") {
					t.Fatalf("expected budget error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			pod := res.StatefulSet.Spec.Template.Spec
			lifecycle := pod.Containers[0].Lifecycle
			if tc.want == "" {
				if lifecycle != nil {
					t.Fatalf("disabled hook: %v", lifecycle)
				}
			} else if lifecycle == nil || lifecycle.PreStop == nil || lifecycle.PreStop.Exec == nil || strings.Join(lifecycle.PreStop.Exec.Command, " ") != "sleep "+tc.want {
				t.Fatalf("unexpected hook: %v", lifecycle)
			}
			if pod.TerminationGracePeriodSeconds == nil {
				t.Fatal("missing terminationGracePeriodSeconds")
			}
			if got := *pod.TerminationGracePeriodSeconds; got != tc.wantGrace {
				t.Fatalf("terminationGracePeriodSeconds = %d, want %d", got, tc.wantGrace)
			}
		})
	}
}

func BenchmarkRenderZooCfg(b *testing.B) {
	c := testCluster()
	for b.Loop() {
		if _, err := RenderZooCfg(c); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuild(b *testing.B) {
	c := testCluster()
	in := BuildInput{Cluster: c, ClusterDomain: "cluster.local", Replicas: c.Spec.Replicas, Seed: SeedMembers(c, "cluster.local")}
	for b.Loop() {
		if _, err := Build(in); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBuildPreservesInputAndOrdersDiscovery(t *testing.T) {
	c := testCluster()
	members := []ensemble.Member{{ID: 2, Host: "second"}, {ID: 1, Host: "first"}}
	res, err := Build(BuildInput{Cluster: c, Seed: members, ClusterDomain: "cluster.local"})
	if err != nil {
		t.Fatal(err)
	}
	if members[0].ID != 2 || members[1].ID != 1 {
		t.Fatal("Build reordered the caller's members")
	}
	if got := res.Discovery.Data["ZOOKEEPER_HOSTS"]; got != "first:2181,second:2181" {
		t.Fatalf("unexpected discovery hosts %q", got)
	}
	if got := res.ConfigMap.Data[DynamicConfigSeedKey]; !strings.HasPrefix(got, "server.1=first:") {
		t.Fatalf("unexpected seed %q", got)
	}
	template := res.StatefulSet.Spec.Template
	want := template.Annotations[RevisionAnnotation]
	if revisionHash(template) != want || template.Annotations[RevisionAnnotation] != want {
		t.Fatal("recomputing the revision changed the hash or the original annotation")
	}
}
