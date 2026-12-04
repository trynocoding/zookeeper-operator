package controller

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/build"
)

func TestClientTLSValidatesSecretAndPinsRunningCA(t *testing.T) {
	zk := testZk(3)
	zk.Spec.ClientTLS = &v1alpha1.ClientTLSSpec{SecretName: "client-tls"}
	const domain = "cluster.local"
	server := build.ClientHostname(zk, domain)
	valid := testTLSSecret(t, zk.Namespace, server)
	for _, tt := range []struct {
		name   string
		secret *corev1.Secret
		pin    string
		err    string
	}{
		{"valid", valid, "", ""},
		{"missing", nil, "", "not found"},
		{"mutable", func() *corev1.Secret { s := valid.DeepCopy(); s.Immutable = nil; return s }(), "", "immutable"},
		{"wrong identity", testTLSSecret(t, zk.Namespace, "another-service.default.svc.cluster.local"), "", "verifying"},
		{"wrong key", func() *corev1.Secret {
			s := valid.DeepCopy()
			s.Data[corev1.TLSPrivateKeyKey] = []byte("never echo secret data")
			return s
		}(), "", "tls.crt/tls.key"},
		{"unsupported key algorithm", testEd25519TLSSecret(t, zk.Namespace, server), "", "RSA and ECDSA"},
		{"different CA", valid, "different", "preserve"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(testScheme(t))
			if tt.secret != nil {
				b.WithObjects(tt.secret)
			}
			r := &ClusterReconciler{Client: b.Build(), ClusterDomain: domain}
			var sts *appsv1.StatefulSet
			if tt.pin != "" {
				sts = build.BuildStatefulSet(build.BuildInput{Cluster: zk, ClientTLSCAHash: tt.pin}, "config")
			}
			config, hash, err := r.clientTLS(t.Context(), zk, sts)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) || strings.Contains(err.Error(), "never echo") {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err != nil || hash == "" || config.ServerName != server || config.InsecureSkipVerify || config.RootCAs == nil {
				t.Fatalf("invalid verified TLS dial configuration: %v", err)
			}
			sts = build.BuildStatefulSet(build.BuildInput{Cluster: zk, ClientTLSCAHash: hash}, "config")
			if _, _, err := r.clientTLS(t.Context(), zk, sts); err != nil {
				t.Fatalf("unchanged trust bundle rejected: %v", err)
			}
		})
	}
}

func testTLSSecret(t *testing.T, namespace, server string) *corev1.Secret {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return testTLSSecretForKey(t, namespace, server, key)
}

func testEd25519TLSSecret(t *testing.T, namespace, server string) *corev1.Secret {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return testTLSSecretForKey(t, namespace, server, key)
}

func testTLSSecretForKey(t *testing.T, namespace, server string, key crypto.Signer) *corev1.Secret {
	t.Helper()
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA and server"}, DNSNames: []string{server},
		IsCA: true, BasicConstraintsValid: true, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "client-tls", Namespace: namespace},
		Type:       corev1.SecretTypeTLS,
		Immutable:  boolPtr(true),
		Data: map[string][]byte{
			corev1.TLSCertKey:       certPEM,
			corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}),
			build.ClientTLSCAKey:    certPEM,
		},
	}
}
