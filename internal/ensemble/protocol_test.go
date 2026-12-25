package ensemble

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
)

func adminClient(t *testing.T, handler http.HandlerFunc) *ZKClient {
	t.Helper()
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	return &ZKClient{http: s.Client(), adminPort: int32(s.Listener.Addr().(*net.TCPAddr).Port)}
}

func TestAdminProtocol(t *testing.T) {
	const valid = `{"myid":1,"is_leader":true,"zabstate":"broadcast","voting":true,"zab_epoch":7}`
	for _, tc := range []struct {
		name, zab, leader string
		ok                bool
	}{
		{"leader", valid, `{"leader_id":1}`, true},
		{"invalid JSON", "{", "", false},
		{"wrong member", `{"myid":2,"zabstate":"broadcast","voting":true}`, `{"leader_id":2}`, false},
		{"missing voting", `{"myid":1,"zabstate":"broadcast"}`, `{"leader_id":2}`, false},
		{"inconsistent leader", valid, `{"leader_id":2}`, false},
		{"leader unavailable", valid, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := adminClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/commands/zabstate":
					io.WriteString(w, tc.zab)
				case "/commands/leader":
					if tc.leader == "" {
						w.WriteHeader(503)
						return
					}
					io.WriteString(w, tc.leader)
				default:
					http.NotFound(w, r)
				}
			})
			got, err := c.Status(t.Context(), []PodRef{{ID: 1, IP: "127.0.0.1"}})
			if err != nil || len(got) != 1 || got[0].Synced != tc.ok || got[0].Reachable != tc.ok || tc.ok && (got[0].Role != "leader" || got[0].Epoch != 7) {
				t.Fatal(got, err)
			}
		})
	}
}

func TestStatusBoundsParallelismAndCancels(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	started := make(chan struct{}, 16)
	c := adminClient(t, func(w http.ResponseWriter, r *http.Request) { started <- struct{}{}; <-r.Context().Done() })
	defer cancel()
	pods := make([]PodRef, 16)
	for i := range pods {
		pods[i] = PodRef{ID: int32(i + 1), IP: "127.0.0.1"}
	}
	done := make(chan error, 1)
	go func() {
		got, err := c.Status(ctx, pods)
		if got != nil {
			t.Error("partial observations returned")
		}
		done <- err
	}()
	for range 8 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("probes did not run concurrently")
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || len(started) > 0 {
		t.Fatal(err, len(started))
	}
}

type testSession struct {
	version    string
	checkpoint string
	block      chan struct{}
}

func (*testSession) Close() {}

func (s *testSession) Create(string, []byte, int32, []zk.ACL) (string, error) {
	if s.block != nil {
		<-s.block
		return "", zk.ErrConnectionClosed
	}
	return "", zk.ErrNodeExists
}

func (s *testSession) Set(_ string, data []byte, _ int32) (*zk.Stat, error) {
	s.checkpoint = string(data)
	return nil, nil
}

func (s *testSession) Get(string) ([]byte, *zk.Stat, error) {
	return []byte("server.1=zk:2888:3888:participant;2181\nversion=" + s.version), nil, nil
}

func (s *testSession) IncrementalReconfig([]string, []string, int64) (*zk.Stat, error) {
	if s.block != nil {
		<-s.block
	}
	return nil, zk.ErrBadVersion
}

func TestMembershipProtocol(t *testing.T) {
	s := &testSession{version: "a"}
	c := ZKClient{conn: s}
	if err := c.ConfirmConfig(t.Context(), 10); err != nil || s.checkpoint != "a" {
		t.Fatal(err, s.checkpoint)
	}
	if err := c.ConfirmConfig(t.Context(), 11); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := c.RemoveMember(t.Context(), 2, 10); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	s.block = make(chan struct{})
	defer close(s.block)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := c.RemoveMember(ctx, 2, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestConfirmConfigTimeout(t *testing.T) {
	s := &testSession{block: make(chan struct{})}
	defer close(s.block)
	c := ZKClient{conn: s}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := c.ConfirmConfig(ctx, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestCancelledMembershipWritesDoNotStart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	// A nil session would panic if either operation dispatched a write.
	c := ZKClient{}
	if err := c.ConfirmConfig(ctx, 10); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.RemoveMember(ctx, 2, 10); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
