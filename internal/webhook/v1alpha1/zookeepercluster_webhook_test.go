package v1alpha1

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	zkv1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func validCluster() *zkv1.ZookeeperCluster {
	return &zkv1.ZookeeperCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "zk", Namespace: "default"},
		Spec: zkv1.ZookeeperClusterSpec{
			Replicas: 3,
			Config: zkv1.ConfigSpec{
				TickTime:                2000,
				InitLimit:               10,
				SyncLimit:               5,
				FourLetterWordWhitelist: []string{"ruok", "srvr", "mntr"},
				AdminServer:             zkv1.AdminServerSpec{Enabled: boolPtr(true), Port: 8080},
				Metrics:                 zkv1.MetricsSpec{Enabled: boolPtr(true), Port: 7000},
			},
			Storage: zkv1.StorageSpec{Data: zkv1.StorageVolumeSpec{
				Size:             resource.MustParse("5Gi"),
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeMode:       corev1.PersistentVolumeFilesystem,
				ReclaimPolicy:    zkv1.ReclaimPolicyRetain,
				StorageClassName: stringPtr("local-path"),
			}},
		},
	}
}

func stringPtr(value string) *string { return &value }

func boolPtr(value bool) *bool { return &value }

func int32Ptr(value int32) *int32 { return &value }

func TestValidateCreateAcceptsValidCluster(t *testing.T) {
	zk := validCluster()
	if err := invalid(zk, validateSpec(&zk.Spec)); err != nil {
		t.Fatalf("valid cluster rejected: %v", err)
	}
}

func TestValidateCreateRejectsPortConflicts(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*zkv1.ConfigSpec)
	}{
		{"admin server uses client port", func(c *zkv1.ConfigSpec) { c.AdminServer.Port = 2181 }},
		{"metrics uses quorum port", func(c *zkv1.ConfigSpec) { c.Metrics.Port = 2888 }},
		{"admin and metrics share a port", func(c *zkv1.ConfigSpec) { c.AdminServer.Port = c.Metrics.Port }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			zk := validCluster()
			tt.mutate(&zk.Spec.Config)
			if errs := validateSpec(&zk.Spec); len(errs) == 0 {
				t.Fatal("expected a port conflict rejection")
			}
		})
	}
}

func TestValidateCreateRejectsUppercaseFourLetterWord(t *testing.T) {
	zk := validCluster()
	zk.Spec.Config.FourLetterWordWhitelist = []string{"RUOK"}
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected uppercase 4lw entry to be rejected")
	}
}

func TestValidateCreateRejectsReservedExtraKey(t *testing.T) {
	zk := validCluster()
	zk.Spec.Config.Extra = map[string]string{"dataDir": "/tmp"}
	errs := validateSpec(&zk.Spec)
	if len(errs) == 0 {
		t.Fatal("expected reserved config.extra key to be rejected at admission")
	}
}

func TestValidateCreateRejectsInvalidExtraSyntax(t *testing.T) {
	zk := validCluster()
	zk.Spec.Config.Extra = map[string]string{"bad=key": "value"}
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected invalid properties syntax to be rejected")
	}
}

func TestValidateCreateRejectsJVMSecurityOverride(t *testing.T) {
	zk := validCluster()
	zk.Spec.JVM.ExtraOptions = []string{"-Dzookeeper.skipACL=yes"}
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected JVM security override to be rejected")
	}
}

func TestValidateCreateRejectsWhitespaceJVMOverrideWithoutLeakingValue(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	zk := validCluster()
	zk.Spec.JVM.ExtraOptions = []string{"-Dfoo=1 -Dzookeeper.skipACL=yes"}
	_, err := validator.ValidateCreate(context.Background(), zk)
	if !apierrors.IsInvalid(err) {
		t.Fatalf("error = %v, want an Invalid API error", err)
	}
	if strings.Contains(err.Error(), "skipACL") || strings.Contains(err.Error(), "extraOptions[") == false {
		t.Fatalf("error should identify the index without echoing the value: %v", err)
	}
}

func TestValidateCreateRejectsLongAndDottedNames(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	zk := validCluster()
	zk.Name = strings.Repeat("a", build.MaxClusterNameLength+1)
	if _, err := validator.ValidateCreate(context.Background(), zk); !apierrors.IsInvalid(err) {
		t.Fatalf("over-long name error = %v, want Invalid", err)
	}
	zk.Name = "zk.example"
	if _, err := validator.ValidateCreate(context.Background(), zk); !apierrors.IsInvalid(err) {
		t.Fatalf("dotted name error = %v, want Invalid", err)
	}
	zk.Name = strings.Repeat("a", build.MaxClusterNameLength)
	if _, err := validator.ValidateCreate(context.Background(), zk); err != nil {
		t.Fatalf("%d-character DNS name rejected: %v", build.MaxClusterNameLength, err)
	}
}

func TestValidateCreateRejectsUnimplementedMetrics(t *testing.T) {
	zk := validCluster()
	zk.Spec.Observability.Metrics.ServiceMonitor = true
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected ServiceMonitor to be rejected")
	}
}

func TestValidateCreateRejectsPausedAndStopped(t *testing.T) {
	zk := validCluster()
	zk.Spec.Operation = zkv1.OperationSpec{Paused: true, Stopped: true}
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected paused and stopped together to be rejected")
	}
}

func TestValidateUpdateAllowsScalingPastUserPDBFloor(t *testing.T) {
	old := validCluster()
	old.Spec.DisruptionBudget.MinAvailable = int32Ptr(2)
	next := old.DeepCopy()
	next.Spec.Replicas = 5
	if _, err := (&ZookeeperClusterValidator{}).ValidateUpdate(context.Background(), old, next); err != nil {
		t.Fatalf("a user floor must not block scaling when the effective PDB still protects quorum: %v", err)
	}
}

func TestClientAuthAdmission(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	plain := validCluster()
	secured := plain.DeepCopy()
	secured.Spec.ClientAuth = &zkv1.ClientAuthSpec{UsersSecretName: "zk-jaas-users"}
	if _, err := validator.ValidateCreate(t.Context(), secured); err != nil {
		t.Fatalf("valid JAAS configuration rejected: %v", err)
	}
	for _, change := range [][2]*zkv1.ZookeeperCluster{{plain, secured}, {secured, plain}} {
		if _, err := validator.ValidateUpdate(t.Context(), change[0], change[1]); !apierrors.IsInvalid(err) {
			t.Errorf("switching the JAAS mode of a live cluster must be rejected: %v", err)
		}
	}
	renewed := secured.DeepCopy()
	renewed.Spec.ClientAuth.UsersSecretName = "zk-jaas-users-v2"
	if _, err := validator.ValidateUpdate(t.Context(), secured, renewed); err != nil {
		t.Fatalf("changing the accounts Secret rejected: %v", err)
	}
	renewed.Spec.ClientAuth.UsersSecretName = "other/namespace"
	if _, err := validator.ValidateCreate(t.Context(), renewed); !apierrors.IsInvalid(err) {
		t.Fatalf("invalid JAAS Secret name was accepted: %v", err)
	}
}

func TestConfigExtraRejectsTrimmedReservedKeys(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	// ZooKeeper trims these characters from a zoo.cfg key, so each one would
	// reach the server as the operator-owned setting it spells.
	for _, key := range []string{"superUser\v", "sessionRequireClientSASLAuth\v", "skipACL\x1f", "clientPortAddress\x00"} {
		cr := validCluster()
		cr.Spec.Config.Extra = map[string]string{key: "true"}
		if _, err := validator.ValidateCreate(t.Context(), cr); !apierrors.IsInvalid(err) {
			t.Errorf("config.extra key %q was accepted on create: %v", key, err)
		}
		if _, err := validator.ValidateUpdate(t.Context(), validCluster(), cr); !apierrors.IsInvalid(err) {
			t.Errorf("config.extra key %q was accepted on update: %v", key, err)
		}
	}
}

func TestClientTLSAdmission(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	plain := validCluster()
	secure := plain.DeepCopy()
	secure.Spec.ClientTLS = &zkv1.ClientTLSSpec{SecretName: "zk-tls"}
	if _, err := validator.ValidateCreate(t.Context(), secure); err != nil {
		t.Fatalf("valid TLS cluster rejected: %v", err)
	}
	for _, change := range [][2]*zkv1.ZookeeperCluster{{plain, secure}, {secure, plain}} {
		if _, err := validator.ValidateUpdate(t.Context(), change[0], change[1]); !apierrors.IsInvalid(err) {
			t.Errorf("changing TLS mode must be rejected, got %v", err)
		}
	}
	renewed := secure.DeepCopy()
	renewed.Spec.ClientTLS.SecretName = "zk-tls-renewed"
	if _, err := validator.ValidateUpdate(t.Context(), secure, renewed); err != nil {
		t.Fatalf("TLS Secret renewal rejected: %v", err)
	}
	for _, tt := range []struct {
		name   string
		mutate func(*zkv1.ZookeeperClusterSpec)
	}{
		{"bad Secret name", func(s *zkv1.ZookeeperClusterSpec) { s.ClientTLS.SecretName = "other/ns" }},
		{"bad pull Secret name", func(s *zkv1.ZookeeperClusterSpec) {
			s.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "other/ns"}}
		}},
		{"AdminServer disabled", func(s *zkv1.ZookeeperClusterSpec) { s.Config.AdminServer.Enabled = boolPtr(false) }},
		{"metrics uses TLS port", func(s *zkv1.ZookeeperClusterSpec) { s.Config.Metrics.Port = zkv1.SecureClientPort }},
		{"wildcard plaintext", func(s *zkv1.ZookeeperClusterSpec) { s.Config.Extra = map[string]string{"clientPortAddress": "0.0.0.0"} }},
		{"TLS downgrade", func(s *zkv1.ZookeeperClusterSpec) {
			s.JVM.ExtraOptions = []string{"-Dzookeeper.client.portUnification=true"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bad := secure.DeepCopy()
			tt.mutate(&bad.Spec)
			if _, err := validator.ValidateCreate(t.Context(), bad); !apierrors.IsInvalid(err) {
				t.Fatalf("invalid TLS cluster accepted: %v", err)
			}
		})
	}
}

func TestRejectsOperatorOwnedListenerConfig(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	for _, tt := range []struct {
		name   string
		mutate func(*zkv1.ZookeeperClusterSpec)
	}{
		{"quorum TLS", func(s *zkv1.ZookeeperClusterSpec) {
			s.Config.Extra = map[string]string{"sslQuorum": "true"}
		}},
		{"admin listener address", func(s *zkv1.ZookeeperClusterSpec) {
			s.Config.Extra = map[string]string{"admin.serverAddress": "127.0.0.1"}
		}},
		{"admin listener TLS", func(s *zkv1.ZookeeperClusterSpec) {
			s.Config.Extra = map[string]string{"admin.portUnification": "true"}
		}},
		{"client port unification", func(s *zkv1.ZookeeperClusterSpec) {
			s.Config.Extra = map[string]string{"client.portUnification": "true"}
		}},
		{"admin JVM option", func(s *zkv1.ZookeeperClusterSpec) {
			s.JVM.ExtraOptions = []string{"-Dzookeeper.admin.portUnification=true"}
		}},
		{"quorum TLS JVM option", func(s *zkv1.ZookeeperClusterSpec) {
			s.JVM.ExtraOptions = []string{"-Dzookeeper.sslQuorum=true"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			zk := validCluster()
			tt.mutate(&zk.Spec)
			if _, err := validator.ValidateCreate(t.Context(), zk); !apierrors.IsInvalid(err) {
				t.Fatalf("operator-owned listener config accepted: %v", err)
			}
		})
	}
}

func TestValidateCreateAcceptsUnreservedConfig(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	for _, tt := range []struct {
		name   string
		mutate func(*zkv1.ZookeeperClusterSpec)
	}{
		{"config extra", func(s *zkv1.ZookeeperClusterSpec) {
			s.Config.Extra = map[string]string{"maxSessionTimeout": "40000"}
		}},
		{"JVM option", func(s *zkv1.ZookeeperClusterSpec) {
			s.JVM.ExtraOptions = []string{"-Dzookeeper.cnxTimeout=5"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			zk := validCluster()
			tt.mutate(&zk.Spec)
			if _, err := validator.ValidateCreate(t.Context(), zk); err != nil {
				t.Fatalf("unreserved config rejected: %v", err)
			}
		})
	}
}

func TestValidateCreateIgnoresDisabledPorts(t *testing.T) {
	zk := validCluster()
	zk.Spec.Config.AdminServer.Enabled = boolPtr(false)
	zk.Spec.Config.AdminServer.Port = zkv1.DefaultClientPort
	zk.Spec.Config.Metrics.Enabled = boolPtr(false)
	zk.Spec.Config.Metrics.Port = zkv1.DefaultClientPort
	if _, err := (&ZookeeperClusterValidator{}).ValidateCreate(context.Background(), zk); err != nil {
		t.Fatalf("disabled ports should not participate in collision checks: %v", err)
	}
}

func TestValidateCreateRejectsStoppedWithEphemeralStorage(t *testing.T) {
	zk := validCluster()
	zk.Spec.Storage.Data.Ephemeral = true
	zk.Spec.Operation.Stopped = true
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected stopped with ephemeral storage to be rejected")
	}
}

func TestValidateCreateRejectsNonClusterIPAdminService(t *testing.T) {
	zk := validCluster()
	zk.Spec.Services.Admin.Type = corev1.ServiceTypeLoadBalancer
	if errs := validateSpec(&zk.Spec); len(errs) == 0 {
		t.Fatal("expected non-ClusterIP AdminServer Service to be rejected")
	}
}

func TestValidateUpdateRejectsImmutableVolumeFields(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*zkv1.ZookeeperClusterSpec)
	}{
		{"shrink", func(s *zkv1.ZookeeperClusterSpec) { s.Storage.Data.Size = resource.MustParse("1Gi") }},
		{"access modes", func(s *zkv1.ZookeeperClusterSpec) {
			s.Storage.Data.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
		}},
		{"volume mode", func(s *zkv1.ZookeeperClusterSpec) {
			s.Storage.Data.VolumeMode = corev1.PersistentVolumeBlock
		}},
		{"ephemeral", func(s *zkv1.ZookeeperClusterSpec) { s.Storage.Data.Ephemeral = true }},
		{"storage class", func(s *zkv1.ZookeeperClusterSpec) { s.Storage.Data.StorageClassName = stringPtr("fast") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := validCluster()
			new := old.DeepCopy()
			tt.mutate(&new.Spec)
			if errs := validateImmutable(&old.Spec, &new.Spec); len(errs) == 0 {
				t.Fatal("expected immutable volume field rejection")
			}
		})
	}
}

func TestValidateUpdateRejectsTransactionLogLayoutChange(t *testing.T) {
	old := validCluster()
	new := old.DeepCopy()
	new.Spec.Storage.TransactionLog = &zkv1.StorageVolumeSpec{Size: resource.MustParse("2Gi")}
	if errs := validateImmutable(&old.Spec, &new.Spec); len(errs) == 0 {
		t.Fatal("expected transaction log layout change to be rejected")
	}
}

func TestValidateUpdateAllowsMetadataOnlyChange(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	old := validCluster()
	old.Spec.Config.Extra = map[string]string{"dataDir": "/tmp"} // invalid spec from an older CRD
	new := old.DeepCopy()
	new.Annotations = map[string]string{"zookeeper.operator.io/approve-upgrade": "hash"}
	if _, err := validator.ValidateUpdate(context.Background(), old, new); err != nil {
		t.Fatalf("metadata-only update must not be blocked: %v", err)
	}
}

func TestValidateUpdateAcceptsSpecChange(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	old := validCluster()
	new := old.DeepCopy()
	new.Spec.Replicas = 5
	new.Spec.Config.SyncLimit = 4
	if _, err := validator.ValidateUpdate(context.Background(), old, new); err != nil {
		t.Fatalf("valid update rejected: %v", err)
	}
}

func TestValidateCreateReturnsInvalidStatus(t *testing.T) {
	validator := &ZookeeperClusterValidator{}
	zk := validCluster()
	zk.Spec.Config.AdminServer.Port = 2181
	_, err := validator.ValidateCreate(context.Background(), zk)
	if !apierrors.IsInvalid(err) {
		t.Fatalf("error = %v, want an Invalid API error", err)
	}
}

func TestStorageExpansionPolicy(t *testing.T) {
	old := validCluster()
	old.Spec.Storage.TransactionLog = &zkv1.StorageVolumeSpec{Size: resource.MustParse("1Gi")}
	next := old.DeepCopy()
	next.Spec.Storage.Data.Size = resource.MustParse("10Gi")
	next.Spec.Storage.TransactionLog.Size = resource.MustParse("2Gi")
	if errs := validateImmutable(&old.Spec, &next.Spec); len(errs) != 0 {
		t.Fatal(errs)
	}
	old.Spec.Storage.Data.Ephemeral = true
	next.Spec.Storage.Data.Ephemeral = true
	if errs := validateImmutable(&old.Spec, &next.Spec); len(errs) == 0 {
		t.Fatal("changed emptyDir limit")
	}
	next.Spec.Storage.TransactionLog.Size = resource.MustParse("0")
	if errs := validateSpec(&next.Spec); len(errs) != 1 || errs[0].Field != "spec.storage.transactionLog.size" {
		t.Fatalf("expected invalid transaction log size, got %v", errs)
	}
}

func TestZonePolicy(t *testing.T) {
	hardZone := corev1.TopologySpreadConstraint{TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.DoNotSchedule, MaxSkew: 1}
	n := int32(3)
	for _, mode := range []string{"Preferred", "Strict", "ZoneAware"} {
		t.Run(mode, func(t *testing.T) {
			zk := validCluster()
			zk.Spec.Availability.Mode = mode
			if mode == "ZoneAware" {
				zk.Spec.Availability.MinDomains = &n
			} else {
				zk.Spec.Scheduling.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{hardZone}
			}
			if errs := validateSpec(&zk.Spec); len(errs) != 0 {
				t.Fatal(errs)
			}
			zk.Spec.Availability.MinDomains = &n
			zk.Spec.Scheduling.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{hardZone}
			want := "spec.availability.minDomains"
			if mode == "ZoneAware" {
				want = "spec.scheduling.topologySpreadConstraints[0]"
			}
			if errs := validateSpec(&zk.Spec); len(errs) != 1 || errs[0].Field != want {
				t.Fatalf("expected error on %s, got %v", want, errs)
			}
		})
	}
}

func TestTerminationAndDurabilityAdmission(t *testing.T) {
	zk := validCluster()
	grace := int64(4)
	zk.Spec.Scheduling.TerminationGracePeriodSeconds = &grace
	if errs := validateSpec(&zk.Spec); len(errs) != 1 || errs[0].Field != "spec.scheduling" ||
		!strings.Contains(errs[0].Detail, "preStopDelaySeconds (5)") ||
		!strings.Contains(errs[0].Detail, "terminationGracePeriodSeconds (4)") ||
		!strings.Contains(errs[0].Detail, "preStopDelaySeconds to 0") {
		t.Fatalf("default delay exhausted budget: %v", errs)
	}
	zero := int64(0)
	zk.Spec.Scheduling.PreStopDelaySeconds = &zero
	if errs := validateSpec(&zk.Spec); len(errs) != 0 {
		t.Fatal(errs)
	}
	zk.Spec.Config.Extra = map[string]string{"forceSync": "no"}
	if errs := validateSpec(&zk.Spec); len(errs) != 1 || errs[0].Field != "spec.config.extra" {
		t.Fatalf("unexpected forceSync config errors: %v", errs)
	}
	zk.Spec.Config.Extra = nil
	zk.Spec.JVM.ExtraOptions = []string{"-Dzookeeper.forceSync=no"}
	if errs := validateSpec(&zk.Spec); len(errs) != 1 || errs[0].Field != "spec.jvm.extraOptions" {
		t.Fatalf("unexpected forceSync JVM errors: %v", errs)
	}
	zk.Spec.Config.Extra = map[string]string{"forceSync": "no"}
	if errs := validateSpec(&zk.Spec); len(errs) != 2 {
		t.Fatalf("expected both forceSync overrides to be reported together: %v", errs)
	}
}
