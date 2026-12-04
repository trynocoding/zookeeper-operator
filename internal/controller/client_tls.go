package controller

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

// clientTLS validates the desired leaf before it can become a Pod revision.
// A shared Service DNS identity lets the Operator dial known Pod IPs without
// weakening certificate verification or depending on Service readiness.
func (r *ClusterReconciler) clientTLS(ctx context.Context, zk *v1alpha1.ZookeeperCluster, sts *appsv1.StatefulSet) (*tls.Config, string, error) {
	if zk.Spec.ClientTLS == nil {
		return nil, "", nil
	}
	var secret corev1.Secret
	key := client.ObjectKey{Namespace: zk.Namespace, Name: zk.Spec.ClientTLS.SecretName}
	if err := r.liveReader().Get(ctx, key, &secret); err != nil {
		return nil, "", fmt.Errorf("reading client TLS Secret %s: %w", key, err)
	}
	if secret.Type != corev1.SecretTypeTLS || secret.Immutable == nil || !*secret.Immutable || !secret.DeletionTimestamp.IsZero() {
		return nil, "", fmt.Errorf("client TLS Secret %s must be an immutable kubernetes.io/tls Secret", key)
	}

	ca := secret.Data[build.ClientTLSCAKey]
	caHash := fmt.Sprintf("%x", sha256.Sum256(ca))
	if sts != nil && sts.Spec.Template.Annotations[build.ClientTLSCAHashAnnotation] != caHash {
		return nil, "", fmt.Errorf("client TLS Secret %s must preserve the running revision's ca.crt bundle", key)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, "", fmt.Errorf("client TLS Secret %s must contain a PEM CA bundle in ca.crt", key)
	}
	pair, err := tls.X509KeyPair(secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, "", fmt.Errorf("client TLS Secret %s does not contain a valid tls.crt/tls.key pair", key)
	}
	// Parse explicitly: crypto/tls can be configured not to retain Leaf.
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, "", fmt.Errorf("client TLS Secret %s contains a malformed leaf certificate", key)
	}
	// ZooKeeper's PEM keystore loads RSA, EC and DSA keys. crypto/tls also
	// accepts Ed25519, which would pass admission and then fail pod startup.
	switch leaf.PublicKeyAlgorithm {
	case x509.RSA, x509.ECDSA:
	default:
		return nil, "", fmt.Errorf("client TLS Secret %s uses unsupported key algorithm %s; ZooKeeper supports RSA and ECDSA",
			key, leaf.PublicKeyAlgorithm)
	}
	intermediates := x509.NewCertPool()
	for _, der := range pair.Certificate[1:] {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, "", fmt.Errorf("client TLS Secret %s contains a malformed certificate chain", key)
		}
		intermediates.AddCert(cert)
	}
	serverName := build.ClientHostname(zk, r.ClusterDomain)
	if _, err := leaf.Verify(x509.VerifyOptions{DNSName: serverName, Roots: roots, Intermediates: intermediates}); err != nil {
		return nil, "", fmt.Errorf("verifying client TLS Secret %s for %s: %w", key, serverName, err)
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: serverName}, caHash, nil
}
