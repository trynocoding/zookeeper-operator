// Package v1alpha1 implements admission validation for the ZookeeperCluster API.
//
// Validation lives in a validating webhook instead of CRD CEL rules so the CRD
// stays installable on Kubernetes versions whose CEL cost budget cannot express
// the checks (notably map-key validation and oldSelf comparisons).
package v1alpha1

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	zkv1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// +kubebuilder:webhook:path=/validate-zookeeper-operator-io-v1alpha1-zookeepercluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=zookeeper.operator.io,resources=zookeeperclusters,verbs=create;update,versions=v1alpha1,name=zookeepercluster-validate.zookeeper.operator.io,admissionReviewVersions=v1

const kind = "ZookeeperCluster"

// ZookeeperClusterValidator rejects invalid create and update requests before
// the object is persisted.
type ZookeeperClusterValidator struct {
	Reader client.Reader
	Client client.Client
}

var _ webhook.CustomValidator = &ZookeeperClusterValidator{}

// ValidateCreate implements webhook.CustomValidator.
func (v *ZookeeperClusterValidator) ValidateCreate(_ context.Context, obj runtime.Object) (admission.Warnings, error) {
	zk, err := asCluster(obj)
	if err != nil {
		return nil, err
	}
	errs := validateName(zk)
	errs = append(errs, validateSpec(&zk.Spec)...)
	return nil, invalid(zk, errs)
}

// ValidateUpdate implements webhook.CustomValidator.
func (v *ZookeeperClusterValidator) ValidateUpdate(ctx context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	oldZK, err := asCluster(oldObj)
	if err != nil {
		return nil, err
	}
	newZK, err := asCluster(newObj)
	if err != nil {
		return nil, err
	}
	// Metadata-only updates (finalizers, approval annotations) must stay possible
	// even if an object created before the webhook existed has an invalid spec.
	if equality.Semantic.DeepEqual(oldZK.Spec, newZK.Spec) {
		return nil, nil
	}
	errs := validateSpec(&newZK.Spec)
	errs = append(errs, validateImmutable(&oldZK.Spec, &newZK.Spec)...)
	if len(errs) == 0 {
		errs = append(errs, v.checkExpansion(ctx, oldZK, newZK)...)
	}
	return nil, invalid(newZK, errs)
}

// ValidateDelete implements webhook.CustomValidator.
func (v *ZookeeperClusterValidator) ValidateDelete(_ context.Context, _ runtime.Object) (admission.Warnings, error) {
	return nil, nil
}

func asCluster(obj runtime.Object) (*zkv1.ZookeeperCluster, error) {
	zk, ok := obj.(*zkv1.ZookeeperCluster)
	if !ok {
		return nil, fmt.Errorf("expected *ZookeeperCluster, got %T", obj)
	}
	return zk, nil
}

func invalid(zk *zkv1.ZookeeperCluster, errs field.ErrorList) error {
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(schema.GroupKind{Group: zkv1.GroupVersion.Group, Kind: kind}, zk.Name, errs)
}

func validateName(zk *zkv1.ZookeeperCluster) field.ErrorList {
	var errs field.ErrorList
	path := field.NewPath("metadata", "name")
	if len(zk.Name) > build.MaxClusterNameLength {
		errs = append(errs, field.TooLong(path, zk.Name, build.MaxClusterNameLength))
	}
	if problems := validation.IsDNS1035Label(zk.Name); len(problems) > 0 {
		errs = append(errs, field.Invalid(path, zk.Name, strings.Join(problems, "; ")))
	}
	return errs
}

func validateSpec(spec *zkv1.ZookeeperClusterSpec) field.ErrorList {
	var errs field.ErrorList
	configPath := field.NewPath("spec", "config")
	cfg := &spec.Config
	if spec.Storage.Data.Size.Sign() <= 0 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "storage", "data", "size"), spec.Storage.Data.Size.String(), "size must be positive"))
	}
	if log := spec.Storage.TransactionLog; log != nil && log.Size.Sign() <= 0 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "storage", "transactionLog", "size"), log.Size.String(), "size must be positive"))
	}
	if spec.Availability.Mode == "ZoneAware" {
		for i, constraint := range spec.Scheduling.TopologySpreadConstraints {
			if constraint.TopologyKey == corev1.LabelTopologyZone && constraint.WhenUnsatisfiable == corev1.DoNotSchedule {
				errs = append(errs, field.Forbidden(field.NewPath("spec", "scheduling", "topologySpreadConstraints").Index(i), "ZoneAware already defines a hard zone constraint"))
			}
		}
	} else if spec.Availability.MinDomains != nil {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "availability", "minDomains"), "requires ZoneAware mode"))
	}

	for i, secret := range spec.ImagePullSecrets {
		path := field.NewPath("spec", "imagePullSecrets").Index(i).Child("name")
		if problems := validation.IsDNS1123Subdomain(secret.Name); len(problems) > 0 {
			errs = append(errs, field.Invalid(path, secret.Name, strings.Join(problems, "; ")))
		}
	}
	if spec.ClientTLS != nil {
		secret := spec.ClientTLS.SecretName
		if problems := validation.IsDNS1123Subdomain(secret); len(problems) > 0 {
			errs = append(errs, field.Invalid(field.NewPath("spec", "clientTLS", "secretName"), secret, strings.Join(problems, "; ")))
		}
		if !cfg.AdminServer.IsEnabled() {
			errs = append(errs, field.Forbidden(configPath.Child("adminServer", "enabled"), "client TLS requires the AdminServer for member observation"))
		}
	}

	if spec.ClientAuth != nil {
		secret := spec.ClientAuth.UsersSecretName
		if problems := validation.IsDNS1123Subdomain(secret); len(problems) > 0 {
			errs = append(errs, field.Invalid(field.NewPath("spec", "clientAuth", "usersSecretName"), secret, strings.Join(problems, "; ")))
		}
	}

	if cfg.AdminServer.IsEnabled() && isZooKeeperPort(spec, cfg.AdminServer.Port) {
		errs = append(errs, field.Invalid(configPath.Child("adminServer", "port"), cfg.AdminServer.Port,
			"enabled AdminServer port conflicts with a ZooKeeper port"))
	}
	if cfg.Metrics.IsEnabled() && isZooKeeperPort(spec, cfg.Metrics.Port) {
		errs = append(errs, field.Invalid(configPath.Child("metrics", "port"), cfg.Metrics.Port,
			"enabled metrics port conflicts with a ZooKeeper port"))
	}
	if cfg.AdminServer.IsEnabled() && cfg.Metrics.IsEnabled() && cfg.AdminServer.Port == cfg.Metrics.Port {
		errs = append(errs, field.Invalid(configPath, cfg,
			"AdminServer and metrics must use different ports"))
	}
	// RenderZooCfg rejects reserved extra keys, invalid properties syntax, bad
	// purge intervals and malformed 4lw whitelists.
	if _, err := build.RenderZooCfg(&zkv1.ZookeeperCluster{Spec: *spec}); err != nil {
		errs = append(errs, renderError(configPath, cfg, err))
	}
	if err := build.ValidateTerminationBudget(spec.Scheduling); err != nil {
		errs = append(errs, field.Invalid(field.NewPath("spec", "scheduling"), field.OmitValueType{}, err.Error()))
	}
	if err := build.ValidateJVMOptions(spec.JVM.ExtraOptions); err != nil {
		// Do not echo the option value: it may contain a superuser digest.
		errs = append(errs, field.Forbidden(field.NewPath("spec", "jvm", "extraOptions"), err.Error()))
	}
	if spec.Observability.Metrics.ServiceMonitor || spec.Observability.Metrics.PrometheusRule {
		errs = append(errs, field.Invalid(field.NewPath("spec", "observability", "metrics"),
			spec.Observability.Metrics, "ServiceMonitor and PrometheusRule are not implemented"))
	}
	if spec.Operation.Paused && spec.Operation.Stopped {
		errs = append(errs, field.Invalid(field.NewPath("spec", "operation"), spec.Operation,
			"paused and stopped cannot both be enabled"))
	}
	if spec.Operation.Stopped && (spec.Storage.Data.Ephemeral ||
		(spec.Storage.TransactionLog != nil && spec.Storage.TransactionLog.Ephemeral)) {
		errs = append(errs, field.Invalid(field.NewPath("spec", "operation", "stopped"),
			spec.Operation.Stopped, "stopping requires persistent data and transaction logs"))
	}
	// The empty value means the CRD default (ClusterIP).
	if adminType := spec.Services.Admin.Type; adminType != "" && adminType != corev1.ServiceTypeClusterIP {
		errs = append(errs, field.Invalid(field.NewPath("spec", "services", "admin", "type"),
			adminType, "AdminServer must use a ClusterIP service"))
	}
	return errs
}

func validateImmutable(old, new *zkv1.ZookeeperClusterSpec) field.ErrorList {
	var errs field.ErrorList
	if (old.ClientTLS == nil) != (new.ClientTLS == nil) {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "clientTLS"), "client TLS mode is immutable"))
	}
	if (old.ClientAuth == nil) != (new.ClientAuth == nil) {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "clientAuth"), "client authentication mode is immutable"))
	}
	errs = append(errs, validateVolumeImmutable(field.NewPath("spec", "storage", "data"),
		&old.Storage.Data, &new.Storage.Data)...)

	oldLog, newLog := old.Storage.TransactionLog, new.Storage.TransactionLog
	logPath := field.NewPath("spec", "storage", "transactionLog")
	switch {
	case (oldLog == nil) != (newLog == nil):
		errs = append(errs, field.Invalid(logPath, newLog, "transaction log volume layout is immutable"))
	case oldLog != nil:
		errs = append(errs, validateVolumeImmutable(logPath, oldLog, newLog)...)
	}
	return errs
}

func validateVolumeImmutable(path *field.Path, old, new *zkv1.StorageVolumeSpec) field.ErrorList {
	var errs field.ErrorList
	if new.Size.Cmp(old.Size) < 0 || (old.Ephemeral && !old.Size.Equal(new.Size)) {
		errs = append(errs, field.Invalid(path.Child("size"), new.Size.String(), "only persistent volume expansion is allowed"))
	}
	if !equality.Semantic.DeepEqual(old.AccessModes, new.AccessModes) ||
		old.VolumeMode != new.VolumeMode ||
		old.Ephemeral != new.Ephemeral {
		errs = append(errs, field.Invalid(path, new,
			"access modes, volume mode and storage type are immutable"))
	}
	if !optionalStringEqual(old.StorageClassName, new.StorageClassName) {
		errs = append(errs, field.Invalid(path.Child("storageClassName"), new.StorageClassName,
			"storageClassName is immutable"))
	}
	return errs
}

func optionalStringEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func isZooKeeperPort(spec *zkv1.ZookeeperClusterSpec, port int32) bool {
	return port == zkv1.DefaultClientPort || port == zkv1.DefaultQuorumPort || port == zkv1.DefaultElectionPort || port == spec.ClientPort()
}

func renderError(path *field.Path, cfg *zkv1.ConfigSpec, err error) *field.Error {
	message := err.Error()
	switch {
	case strings.Contains(message, "config.extra"):
		return field.Invalid(path.Child("extra"), cfg.Extra, message)
	case strings.Contains(message, "4lw"):
		return field.Invalid(path.Child("fourLetterWordWhitelist"), cfg.FourLetterWordWhitelist, message)
	case strings.Contains(message, "autopurge"):
		return field.Invalid(path.Child("autopurge"), cfg.Autopurge, message)
	default:
		return field.Invalid(path, cfg, message)
	}
}

// Check a representative existing PVC for each volume before committing an
// irreversible size increase. Server dry-run honors storage admission without
// granting the manager cluster-wide StorageClass permissions. The controller
// still checks every claim at execution time (quota and policies can change).
func (v *ZookeeperClusterValidator) checkExpansion(ctx context.Context, old, next *zkv1.ZookeeperCluster) field.ErrorList {
	var errs field.ErrorList
	check := func(volume, fieldName string, before, after *zkv1.StorageVolumeSpec) {
		if before == nil || after == nil || after.Size.Cmp(before.Size) <= 0 {
			return
		}
		path := field.NewPath("spec", "storage", fieldName, "size")
		key := client.ObjectKey{Namespace: old.Namespace, Name: volume + "-" + build.PodName(old, 0)}
		if v.Reader == nil || v.Client == nil {
			errs = append(errs, field.InternalError(path, fmt.Errorf("PVC preflight client is not configured")))
			return
		}
		// Retry only stale writes. Recheck ownership and deletion on each read.
		for attempt := range 3 {
			var pvc corev1.PersistentVolumeClaim
			err := v.Reader.Get(ctx, key, &pvc)
			if apierrors.IsNotFound(err) && attempt == 0 {
				return
			}
			if err != nil {
				errs = append(errs, field.InternalError(path, err))
				return
			}
			if old.UID == "" || pvc.Labels[build.ClusterUIDLabel] != string(old.UID) {
				errs = append(errs, field.Forbidden(path, "cannot verify ownership of PVC "+key.Name))
				return
			}
			if !pvc.DeletionTimestamp.IsZero() {
				errs = append(errs, field.Forbidden(path, "PVC "+key.Name+" is being deleted"))
				return
			}
			if pvc.Spec.Resources.Requests.Storage().Cmp(after.Size) >= 0 {
				return
			}
			original := pvc.DeepCopy()
			pvc.Spec.Resources.Requests[corev1.ResourceStorage] = after.Size.DeepCopy()
			err = v.Client.Patch(ctx, &pvc, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}), client.DryRunAll)
			if apierrors.IsConflict(err) {
				continue
			}
			if err != nil {
				errs = append(errs, field.Forbidden(path, fmt.Sprintf("PVC %s expansion preflight: %v", key.Name, err)))
			}
			return
		}
		errs = append(errs, field.InternalError(path, fmt.Errorf("PVC %s changed repeatedly during expansion preflight; retry the update", key.Name)))
	}
	check(build.DataVolumeName, "data", &old.Spec.Storage.Data, &next.Spec.Storage.Data)
	check(build.TransactionLogVolumeName, "transactionLog", old.Spec.Storage.TransactionLog, next.Spec.Storage.TransactionLog)
	return errs
}
