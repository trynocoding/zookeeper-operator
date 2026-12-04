package controller

import (
	"slices"
	"testing"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func TestExpectedMembershipComparesClientAddress(t *testing.T) {
	const domain = "cluster.local"
	r := &ClusterReconciler{ClusterDomain: domain}
	zk := testZk(3)
	zk.Spec.ClientTLS = &v1alpha1.ClientTLSSpec{SecretName: "client-tls"}

	// Use committed ZooKeeper wire values independently of the member builder.
	secure, err := ensemble.ParseConfig(`server.1=zk-0.zk-headless.default.svc.cluster.local:2888:3888:participant;127.0.0.1:2181
server.2=zk-1.zk-headless.default.svc.cluster.local:2888:3888:participant;127.0.0.1:2181
server.3=zk-2.zk-headless.default.svc.cluster.local:2888:3888:participant;127.0.0.1:2181
version=1
`)
	if err != nil {
		t.Fatal(err)
	}
	configWith := func(members []ensemble.Member) *observed {
		return &observed{config: &ensemble.Config{Members: members}}
	}

	if !r.expectedMembership(zk, &observed{config: secure}) {
		t.Fatal("matching TLS membership must be accepted")
	}

	for _, tt := range []struct {
		name   string
		mutate func(*ensemble.Member)
	}{
		{"missing client host", func(m *ensemble.Member) { m.ClientHost = "" }},
		{"non-loopback client host", func(m *ensemble.Member) { m.ClientHost = "10.0.0.1" }},
		{"wrong client port", func(m *ensemble.Member) { m.ClientPort = v1alpha1.SecureClientPort }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mixed := slices.Clone(secure.Members)
			tt.mutate(&mixed[len(mixed)-1])
			if r.expectedMembership(zk, configWith(mixed)) {
				t.Fatal("TLS membership must be rejected when only the last member has a mismatched client address")
			}
		})
	}

	// A committed plaintext line has no client host. It must not be mistaken
	// for the TLS seed, or the operator would report convergence it never
	// reached.
	withoutHost := slices.Clone(secure.Members)
	for i := range withoutHost {
		withoutHost[i].ClientHost = ""
	}
	if r.expectedMembership(zk, configWith(withoutHost)) {
		t.Fatal("TLS membership without the loopback client address must be rejected")
	}

	// The reverse: a plaintext cluster must not accept a loopback client host.
	zk.Spec.ClientTLS = nil
	if r.expectedMembership(zk, &observed{config: secure}) {
		t.Fatal("plaintext membership with a client host must be rejected")
	}
	if !r.expectedMembership(zk, configWith(withoutHost)) {
		t.Fatal("matching plaintext membership must be accepted")
	}
}
