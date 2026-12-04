package build

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
)

const (
	loopbackClientHost    = "127.0.0.1"
	clientTLSSecretVolume = "client-tls-secret"
	clientTLSSecretDir    = "/client-tls-secret"
	clientTLSRuntime      = "client-tls"
	clientTLSRuntimeDir   = "/client-tls"

	// ClientTLSCAHashAnnotation pins the trust bundle of the running template.
	ClientTLSCAHashAnnotation = "zookeeper.operator.io/client-tls-ca-hash"
	// ClientTLSCAKey contains the PEM CA bundle in the user's TLS Secret.
	ClientTLSCAKey = "ca.crt"
)

// ClientHostname is both the internal client Service DNS name and the shared
// server identity the Operator verifies while connecting to individual Pod IPs.
func ClientHostname(c *v1alpha1.ZookeeperCluster, clusterDomain string) string {
	return fmt.Sprintf("%s.%s.svc.%s", ClientServiceName(c), c.Namespace, clusterDomain)
}

func configureClientTLS(in BuildInput, init, server *corev1.Container, readiness *corev1.Probe) []corev1.Volume {
	init.Args[0] += fmt.Sprintf(`
# ZooKeeper's PEM keystore requires a PKCS#8 key and the certificate chain.
umask 077
openssl pkcs8 -topk8 -nocrypt -in %[1]s/tls.key -out %[2]s/server.pem
cat %[1]s/tls.crt >> %[2]s/server.pem
cp %[1]s/ca.crt %[2]s/ca.crt`, clientTLSSecretDir, clientTLSRuntimeDir)

	runtime := corev1.VolumeMount{Name: clientTLSRuntime, MountPath: clientTLSRuntimeDir}
	// The init container needs write access to generate the PEM key store; the
	// main container only reads it. Append the writable copy first, then flip
	// the flag for the server's mount.
	init.VolumeMounts = append(init.VolumeMounts, runtime, corev1.VolumeMount{
		Name: clientTLSSecretVolume, MountPath: clientTLSSecretDir, ReadOnly: true,
	})
	runtime.ReadOnly = true
	server.VolumeMounts = append(server.VolumeMounts, runtime)
	server.Env = append(server.Env, corev1.EnvVar{
		Name: "ZOOKEEPER_TLS_SERVER_NAME", Value: ClientHostname(in.Cluster, in.ClusterDomain),
	})
	// Only add the TLS check to readiness: a bad certificate must remove the
	// endpoint from the client Service, not cause a liveness restart loop.
	readiness.Exec.Command[2] += fmt.Sprintf(` && openssl s_client -brief -connect 127.0.0.1:%d -servername "$ZOOKEEPER_TLS_SERVER_NAME" -verify_hostname "$ZOOKEEPER_TLS_SERVER_NAME" -verify_return_error -CAfile %s/ca.crt </dev/null >/dev/null 2>&1`,
		v1alpha1.SecureClientPort, clientTLSRuntimeDir)

	return []corev1.Volume{
		{Name: clientTLSSecretVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: in.Cluster.Spec.ClientTLS.SecretName,
			Items: []corev1.KeyToPath{
				{Key: corev1.TLSCertKey, Path: corev1.TLSCertKey},
				{Key: corev1.TLSPrivateKeyKey, Path: corev1.TLSPrivateKeyKey},
				{Key: ClientTLSCAKey, Path: ClientTLSCAKey},
			},
		}}},
		{Name: clientTLSRuntime, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
	}
}
