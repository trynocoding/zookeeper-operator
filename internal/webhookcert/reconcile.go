package webhookcert

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

const (
	DefaultNamespace           = "zookeeper-operator-system"
	DefaultService             = "zookeeper-operator-webhook-service"
	DefaultServingSecret       = "zookeeper-operator-webhook-cert"
	DefaultConfiguration       = "zookeeper-operator-validating-webhook-configuration"
	DefaultWebhook             = "zookeepercluster-validate.zookeeper.operator.io"
	releaseNameAnnotation      = "meta.helm.sh/release-name"
	releaseNamespaceAnnotation = "meta.helm.sh/release-namespace"
)

type Options struct {
	Namespace, Service, ServingSecret, SigningSecret string
	Configuration, Webhook, Release, CAFile          string
	Policy                                           Policy
	Force                                            bool
}

func (o Options) Validate() error {
	if errs := validation.IsDNS1123Label(o.Namespace); len(errs) != 0 {
		return fmt.Errorf("invalid namespace %q: %s", o.Namespace, errs[0])
	}
	if errs := validation.IsDNS1035Label(o.Service); len(errs) != 0 {
		return fmt.Errorf("invalid service %q: %s", o.Service, errs[0])
	}
	for _, field := range []struct{ label, value string }{
		{"serving Secret", o.ServingSecret},
		{"signing Secret", o.SigningSecret}, {"webhook configuration", o.Configuration}, {"webhook", o.Webhook},
	} {
		if errs := validation.IsDNS1123Subdomain(field.value); len(errs) != 0 {
			return fmt.Errorf("invalid %s %q: %s", field.label, field.value, errs[0])
		}
	}
	if o.ServingSecret == o.SigningSecret {
		return errors.New("signing and serving Secret must have different names")
	}
	return nil
}

func (o Options) owner(annotations map[string]string) error {
	if o.Release == "" {
		if annotations[releaseNameAnnotation] != "" || annotations[releaseNamespaceAnnotation] != "" {
			return errors.New("object belongs to a Helm release; use the Helm certificate workflow")
		}
		return nil
	}
	if annotations[releaseNameAnnotation] != o.Release || annotations[releaseNamespaceAnnotation] != o.Namespace {
		return fmt.Errorf("object does not belong to Helm release %s/%s", o.Namespace, o.Release)
	}
	return nil
}

func (o Options) metadata(name string) metav1.ObjectMeta {
	m := metav1.ObjectMeta{Name: name, Namespace: o.Namespace, Labels: map[string]string{"app.kubernetes.io/component": "webhook-certificate"}}
	if o.Release != "" {
		m.Labels["app.kubernetes.io/instance"] = o.Release
		m.Annotations = map[string]string{releaseNameAnnotation: o.Release, releaseNamespaceAnnotation: o.Namespace}
	}
	return m
}

func (o Options) host() string { return o.Service + "." + o.Namespace + ".svc" }

func (o Options) lookup(ctx context.Context, cli kubernetes.Interface) (*admissionv1.ValidatingWebhookConfiguration, int, error) {
	cfg, err := cli.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, o.Configuration, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if err := o.owner(cfg.Annotations); err != nil {
		return nil, 0, fmt.Errorf("webhook configuration %s: %w", cfg.Name, err)
	}
	for i, webhook := range cfg.Webhooks {
		if webhook.Name == o.Webhook {
			svc := webhook.ClientConfig.Service
			if svc == nil || svc.Name != o.Service || svc.Namespace != o.Namespace {
				return nil, 0, fmt.Errorf("webhook %q does not target %s; Service identity is immutable", o.Webhook, o.host())
			}
			return cfg, i, nil
		}
	}
	return nil, 0, fmt.Errorf("webhook %q not found in %s", o.Webhook, cfg.Name)
}

func (o Options) getSecret(ctx context.Context, cli kubernetes.Interface, name string) (*corev1.Secret, error) {
	s, err := cli.CoreV1().Secrets(o.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := o.owner(s.Annotations); err != nil {
		return nil, fmt.Errorf("Secret %s/%s: %w", o.Namespace, name, err)
	}
	return s, nil
}

// Ensure bootstraps a clean installation or renews a leaf without changing trust.
// Renew mode never creates Secrets, and requires a live, matching caBundle.
func (o Options) Ensure(ctx context.Context, cli kubernetes.Interface, now time.Time, renew bool) error {
	if err := o.Policy.Validate(); err != nil {
		return err
	}
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error { return o.ensure(ctx, cli, now, renew) })
}

func (o Options) ensure(ctx context.Context, cli kubernetes.Interface, now time.Time, renew bool) error {
	cfg, i, err := o.lookup(ctx, cli)
	if err != nil {
		return err
	}
	var trust []byte
	if cfg != nil {
		trust = cfg.Webhooks[i].ClientConfig.CABundle
	}
	if renew && len(trust) == 0 {
		return errors.New("webhook caBundle is missing; run CA injection before renewing")
	}
	signer, err := o.getSecret(ctx, cli, o.SigningSecret)
	if err != nil {
		return err
	}
	serving, err := o.getSecret(ctx, cli, o.ServingSecret)
	if err != nil {
		return err
	}
	if renew && (signer == nil || serving == nil) {
		return errors.New("renewal requires both the signing and serving Secrets; recover the missing Secret first")
	}
	secrets := cli.CoreV1().Secrets(o.Namespace)
	if signer == nil {
		if cfg != nil || serving != nil {
			return errors.New("signing CA is missing for an existing installation; restore it instead of generating a new CA")
		}
		data, err := newCA(o.host(), now, o.Policy.caLifetime())
		if err != nil {
			return err
		}
		signer, err = secrets.Create(ctx, &corev1.Secret{ObjectMeta: o.metadata(o.SigningSecret), Data: data}, metav1.CreateOptions{})
		if err != nil {
			return err
		}
	}
	ca, err := loadAuthority(signer.Data, now)
	if err != nil {
		return err
	}
	if len(trust) > 0 {
		if err := checkBundle(trust, ca.cert); err != nil {
			return err
		}
	}
	if ca.cert.NotAfter.Sub(now) <= o.Policy.warnBeforeCA() {
		slog.Warn("webhook CA approaching renewal limit; plan root rotation", "notAfter", ca.cert.NotAfter, "servingValidityDays", o.Policy.ServingValidityDays)
	}
	if serving != nil {
		leaf, err := checkLeaf(serving.Data, ca.cert, o.host(), now)
		if err != nil {
			return err
		}
		remaining := leaf.NotAfter.Sub(now)
		due := remaining <= 0 // Bootstrap repairs expiry but leaves scheduled renewal to the CronJob.
		if renew {
			due = o.Force || remaining <= o.Policy.renewBefore()
		}
		if !due {
			slog.Info("reusing webhook certificate", "leafNotAfter", leaf.NotAfter, "caNotAfter", ca.cert.NotAfter)
			return nil
		}
	}
	data, err := ca.sign(o.host(), signer.Data[CACert], now, o.Policy.leafLifetime())
	if err != nil {
		return err
	}
	if serving == nil {
		_, err = secrets.Create(ctx, &corev1.Secret{ObjectMeta: o.metadata(o.ServingSecret), Type: corev1.SecretTypeTLS, Data: data}, metav1.CreateOptions{})
	} else {
		// Update with the read resourceVersion; cert and key change together.
		serving.Data[corev1.TLSCertKey], serving.Data[corev1.TLSPrivateKeyKey] = data[corev1.TLSCertKey], data[corev1.TLSPrivateKeyKey]
		_, err = secrets.Update(ctx, serving, metav1.UpdateOptions{})
	}
	if err != nil {
		return err
	}
	slog.Info("webhook serving certificate issued under the existing CA", "service", o.host())
	return nil
}

// Inject sets an empty caBundle, treating a bundle that already trusts the
// serving CA as a no-op. It never replaces existing trust roots.
func (o Options) Inject(ctx context.Context, cli kubernetes.Interface, now time.Time) error {
	cfg, i, err := o.lookup(ctx, cli)
	if err != nil {
		return err
	}
	if cfg == nil {
		return errors.New("webhook configuration is missing")
	}
	var caPEM []byte
	if o.CAFile != "" {
		caPEM, err = os.ReadFile(o.CAFile)
		if err != nil {
			return err
		}
	} else {
		s, err := o.getSecret(ctx, cli, o.ServingSecret)
		if err != nil {
			return err
		}
		if s == nil {
			return errors.New("serving Secret is missing")
		}
		caPEM = s.Data[CACert]
	}
	ca, err := parseOne(caPEM)
	if err != nil {
		return err
	}
	if err := checkRoot(ca, now); err != nil {
		return err
	}
	if trust := cfg.Webhooks[i].ClientConfig.CABundle; len(trust) > 0 {
		return checkBundle(trust, ca)
	}
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/resourceVersion", "value": cfg.ResourceVersion},
		{"op": "add", "path": fmt.Sprintf("/webhooks/%d/clientConfig/caBundle", i), "value": caPEM},
	})
	if err != nil {
		return err
	}
	_, err = cli.AdmissionregistrationV1().ValidatingWebhookConfigurations().Patch(ctx, cfg.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
	if err == nil {
		slog.Info("webhook CA injected", "configuration", cfg.Name)
	}
	return err
}
