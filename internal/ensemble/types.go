// Package ensemble provides a narrow, typed view of a running ZooKeeper ensemble:
// current dynamic membership, per-member runtime roles, and online membership changes.
package ensemble

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
)

var (
	// ErrNoDynamicConfig means the ensemble is not running with dynamic reconfiguration.
	ErrNoDynamicConfig = errors.New("zookeeper ensemble has no dynamic configuration")
	// ErrConflict means the configuration version changed between read and write.
	ErrConflict = errors.New("zookeeper configuration version conflict")
	// ErrUnavailable means no member could be reached.
	ErrUnavailable = errors.New("zookeeper ensemble is unavailable")
)

// Member is one configured voting member.
type Member struct {
	ID           int32
	Host         string
	Role         string // participant or observer
	QuorumPort   int32
	ElectionPort int32
	ClientPort   int32
	ClientHost   string // empty for the wildcard address
}

// Config is the current dynamic membership stored in /zookeeper/config.
type Config struct {
	Members []Member
	Version int64
	Raw     string
}

// MemberStatus is the runtime state of a pod/member.
type MemberStatus struct {
	ID        int32
	PodName   string
	PodIP     string
	Role      string
	Reachable bool
	Synced    bool
	Voting    *bool
	LeaderID  int32
	Epoch     int64
}

// PodRef identifies a ZooKeeper pod.
type PodRef struct {
	ID        int32
	Name      string
	IP        string
	Ordinal   int32
	AdminPort *int32
}

// Client is the operator's view of the ensemble. Implementations must be safe for a
// single reconcile at a time; a new Client is created per reconcile in production.
type Client interface {
	Config(ctx context.Context) (*Config, error)
	Status(ctx context.Context, pods []PodRef) ([]MemberStatus, error)
	AddMember(ctx context.Context, member Member, version int64) error
	RemoveMember(ctx context.Context, id int32, version int64) error
	ConfirmConfig(ctx context.Context, version int64) error
	Close() error
}

// ServerLine renders a member in the format expected by the reconfig API, for example:
// server.4=zk-3.zk-headless.default.svc.cluster.local:2888:3888:participant;2181
func (m Member) ServerLine() string {
	role := m.Role
	if role == "" {
		role = "participant"
	}
	quorumPort := m.QuorumPort
	if quorumPort == 0 {
		quorumPort = 2888
	}
	electionPort := m.ElectionPort
	if electionPort == 0 {
		electionPort = 3888
	}
	clientPort := m.ClientPort
	if clientPort == 0 {
		clientPort = 2181
	}
	client := strconv.Itoa(int(clientPort))
	if m.ClientHost != "" {
		client = net.JoinHostPort(m.ClientHost, client)
	}
	return fmt.Sprintf("server.%d=%s:%d:%d:%s;%s", m.ID, m.Host, quorumPort, electionPort, role, client)
}
