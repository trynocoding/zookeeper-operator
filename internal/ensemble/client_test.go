package ensemble

import (
	"errors"
	"testing"
)

func TestParseConfig(t *testing.T) {
	raw := `server.3=zk-2.zk-headless.default.svc.cluster.local:2888:3888:participant;0.0.0.0:2181
server.1=zk-0.zk-headless.default.svc.cluster.local:2888:3888:participant;2181
server.2=zk-1.zk-headless.default.svc.cluster.local:2888:3888:observer;2181
version=100000000
`
	cfg, err := ParseConfig(raw)
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	if cfg.Version != 0x100000000 {
		t.Fatalf("version = %d, want %d", cfg.Version, int64(0x100000000))
	}
	if len(cfg.Members) != 3 {
		t.Fatalf("members = %d, want 3", len(cfg.Members))
	}
	if cfg.Members[0].ID != 1 || cfg.Members[1].ID != 2 || cfg.Members[2].ID != 3 {
		t.Fatalf("members not sorted by id: %+v", cfg.Members)
	}
	if cfg.Members[1].Role != "observer" {
		t.Fatalf("role = %q, want observer", cfg.Members[1].Role)
	}
	if cfg.Members[0].Host != "zk-0.zk-headless.default.svc.cluster.local" {
		t.Fatalf("host = %q", cfg.Members[0].Host)
	}
}

func TestParseConfigWithoutMembers(t *testing.T) {
	_, err := ParseConfig("tickTime=2000\n")
	if !errors.Is(err, ErrNoDynamicConfig) {
		t.Fatalf("err = %v, want ErrNoDynamicConfig", err)
	}
}

func TestSuperUserDigest(t *testing.T) {
	got := SuperUserDigest("super", "admin")
	want := "super:xQJmxLMiHGwaqBvst5y6rkB6HQs="
	if got != want {
		t.Fatalf("digest = %q, want %q", got, want)
	}
}

func TestMemberServerLine(t *testing.T) {
	m := Member{ID: 4, Host: "zk-3.zk-headless.default.svc.cluster.local"}
	want := "server.4=zk-3.zk-headless.default.svc.cluster.local:2888:3888:participant;2181"
	if got := m.ServerLine(); got != want {
		t.Fatalf("ServerLine = %q, want %q", got, want)
	}
}
