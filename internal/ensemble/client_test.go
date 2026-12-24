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

func TestClientLoopbackAddressRoundTrips(t *testing.T) {
	const entry = "server.1=zk-0:2888:3888:participant;127.0.0.1:2181"
	cfg, err := ParseConfig(entry + "\nversion=1\n")
	if err != nil {
		t.Fatal(err)
	}
	if line := cfg.Members[0].ServerLine(); line != entry {
		t.Fatalf("after parsing: %q, want %q", line, entry)
	}
}

func TestParseConfigWithoutMembers(t *testing.T) {
	_, err := ParseConfig("tickTime=2000\n")
	if !errors.Is(err, ErrNoDynamicConfig) {
		t.Fatalf("err = %v, want ErrNoDynamicConfig", err)
	}
}

func TestParseConfigRejectsMalformedMembers(t *testing.T) {
	for _, raw := range []string{
		"server.1=host:2888;2181\nversion=1\n",
		"server.1=host:2888:3888:participant:extra;2181\nversion=1\n",
		"server.1=:2888:3888:participant;2181\nversion=1\n",
		"server.1=host:not-a-port:3888:participant;2181\nversion=1\n",
		"server.1=host:2888:3888:stranger;2181\nversion=1\n",
		"server.1=host:2888:3888:participant;not-a-port\nversion=1\n",
		"server.1=host:2888:3888:participant;2181\nserver.1=host:2888:3888:participant;2181\nversion=1\n",
	} {
		if _, err := ParseConfig(raw); err == nil {
			t.Fatalf("expected an error for %q", raw)
		}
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

func BenchmarkParseConfig(b *testing.B) {
	const raw = `server.3=zk-2.zk-headless.default.svc.cluster.local:2888:3888:participant;2181
server.1=zk-0.zk-headless.default.svc.cluster.local:2888:3888:participant;2181
server.2=zk-1.zk-headless.default.svc.cluster.local:2888:3888:observer;2181
version=100000000
`
	for b.Loop() {
		if _, err := ParseConfig(raw); err != nil {
			b.Fatal(err)
		}
	}
}
