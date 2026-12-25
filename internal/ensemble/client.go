package ensemble

import (
	"cmp"
	"context"
	"crypto/sha1" //nolint:gosec // ZooKeeper digest authentication requires SHA-1.
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	configZnode  = "/zookeeper/config"
	dialTimeout  = 10 * time.Second
	adminTimeout = 3 * time.Second
)

// Dial connects to the first reachable member and authenticates with the cluster
// superuser. endpoints are host:port strings.
func Dial(ctx context.Context, endpoints []string, superUser string, adminPort int32, tlsConfig *tls.Config) (*ZKClient, error) {
	return dial(ctx, endpoints, superUser, "", "", adminPort, tlsConfig)
}

// DialSASL uses the ZooKeeper SASL DIGEST-MD5 handshake instead of a digest auth packet.
func DialSASL(ctx context.Context, endpoints []string, username, password string, adminPort int32, tlsConfig *tls.Config) (*ZKClient, error) {
	if username == "" || password == "" {
		return nil, errors.New("missing ZooKeeper SASL credentials")
	}
	return dial(ctx, endpoints, "", username, password, adminPort, tlsConfig)
}

func dial(ctx context.Context, endpoints []string, superUser, username, password string, adminPort int32, tlsConfig *tls.Config) (*ZKClient, error) {
	if len(endpoints) == 0 {
		return nil, ErrUnavailable
	}
	dial := net.DialTimeout
	if tlsConfig != nil {
		dial = func(network, address string, timeout time.Duration) (net.Conn, error) {
			return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, network, address, tlsConfig)
		}
	}
	if username != "" {
		transport := dial
		dial = func(network, address string, timeout time.Duration) (net.Conn, error) {
			socket, err := transport(network, address, timeout)
			if err != nil {
				return nil, err
			}
			return &saslConn{Conn: socket, username: username, password: password}, nil
		}
	}
	conn, events, err := zk.Connect(endpoints, dialTimeout, zk.WithLogInfo(false), zk.WithDialer(dial))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	deadline := time.After(dialTimeout)
	for {
		select {
		case event, ok := <-events:
			if !ok {
				conn.Close()
				return nil, fmt.Errorf("%w: connection closed before session", ErrUnavailable)
			}
			if event.State == zk.StateHasSession {
				goto sessionReady
			}
		case <-ctx.Done():
			conn.Close()
			return nil, ctx.Err()
		case <-deadline:
			conn.Close()
			return nil, fmt.Errorf("%w: timed out connecting to %v", ErrUnavailable, endpoints)
		}
	}
sessionReady:

	if superUser != "" {
		if err := conn.AddAuth("digest", []byte(superUser)); err != nil {
			conn.Close()
			return nil, fmt.Errorf("zookeeper authentication failed: %w", err)
		}
	}
	return &ZKClient{conn: conn, http: &http.Client{Timeout: adminTimeout}, adminPort: adminPort}, nil
}

type session interface {
	Get(string) ([]byte, *zk.Stat, error)
	Create(string, []byte, int32, []zk.ACL) (string, error)
	Set(string, []byte, int32) (*zk.Stat, error)
	IncrementalReconfig([]string, []string, int64) (*zk.Stat, error)
	Close()
}

// ZKClient implements Client against a live ZooKeeper ensemble.
type ZKClient struct {
	conn      session
	http      *http.Client
	adminPort int32
}

// SuperUserAuth returns the ZooKeeper digest auth string for username/password.
func SuperUserAuth(username, password string) string {
	return username + ":" + password
}

// SuperUserDigest returns the value for
// -Dzookeeper.DigestAuthenticationProvider.superDigest=username:<digest>.
func SuperUserDigest(username, password string) string {
	sum := sha1.Sum([]byte(username + ":" + password)) //nolint:gosec
	return username + ":" + base64.StdEncoding.EncodeToString(sum[:])
}

// Config reads /zookeeper/config. The znode is the canonical source of the current
// dynamic membership and its configuration version.
func (c *ZKClient) Config(ctx context.Context) (*Config, error) {
	data, _, err := c.get(ctx, configZnode)
	if err != nil {
		return nil, err
	}
	return ParseConfig(string(data))
}

// ParseConfig parses the content of /zookeeper/config.
func ParseConfig(raw string) (*Config, error) {
	cfg := &Config{Raw: raw}
	seenVersion := false
	seenIDs := map[int32]struct{}{}
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch {
		case key == "version":
			version, err := strconv.ParseUint(value, 16, 63)
			if err != nil || seenVersion {
				return nil, fmt.Errorf("invalid ZooKeeper configuration version %q", value)
			}
			cfg.Version, seenVersion = int64(version), true
		case strings.HasPrefix(key, "server."):
			member, err := parseMember(key, value)
			if err != nil {
				return nil, err
			}
			if _, duplicate := seenIDs[member.ID]; duplicate {
				return nil, fmt.Errorf("duplicate ZooKeeper member id %d", member.ID)
			}
			seenIDs[member.ID] = struct{}{}
			cfg.Members = append(cfg.Members, member)
		}
	}
	if len(cfg.Members) == 0 || !seenVersion {
		return nil, ErrNoDynamicConfig
	}
	slices.SortFunc(cfg.Members, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	return cfg, nil
}

func parseMember(key, value string) (Member, error) {
	idText := strings.TrimPrefix(key, "server.")
	id, err := strconv.ParseInt(idText, 10, 32)
	if err != nil || id <= 0 {
		return Member{}, fmt.Errorf("invalid server id %q", idText)
	}

	address, clientPortText, _ := strings.Cut(value, ";")
	host, ports, _ := strings.Cut(address, ":")
	quorum, rest, ok := strings.Cut(ports, ":")
	election, role, _ := strings.Cut(rest, ":")
	if !ok || host == "" || strings.Contains(role, ":") {
		return Member{}, fmt.Errorf("invalid server address %q", value)
	}
	parsePort := func(text string) (int32, error) {
		p, err := strconv.ParseInt(text, 10, 32)
		if err != nil || p <= 0 || p > 65535 {
			return 0, fmt.Errorf("invalid port %q", text)
		}
		return int32(p), nil
	}
	quorumPort, err := parsePort(quorum)
	if err != nil {
		return Member{}, fmt.Errorf("server %d: %w", id, err)
	}
	electionPort, err := parsePort(election)
	if err != nil {
		return Member{}, fmt.Errorf("server %d: %w", id, err)
	}
	member := Member{ID: int32(id), Host: host, Role: "participant", QuorumPort: quorumPort, ElectionPort: electionPort}
	if role != "" {
		if role != "participant" && role != "observer" {
			return Member{}, fmt.Errorf("server %d: invalid role %q", id, role)
		}
		member.Role = role
	}
	if clientPortText != "" {
		if host, port, err := net.SplitHostPort(clientPortText); err == nil {
			clientPortText = port
			if !net.ParseIP(host).IsUnspecified() {
				member.ClientHost = host
			}
		}
		port, err := parsePort(clientPortText)
		if err != nil {
			return Member{}, fmt.Errorf("server %d: %w", id, err)
		}
		member.ClientPort = port
	}
	return member, nil
}

// Status uses the local Zab phase and leader identity rather than inferring
// synchronization from a Pod readiness probe or the server role alone.
func (c *ZKClient) Status(ctx context.Context, pods []PodRef) ([]MemberStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	statuses := make([]MemberStatus, len(pods))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(8, len(pods)) {
		workers.Go(func() {
			for i := range jobs {
				pod := pods[i]
				status := &statuses[i]
				*status = MemberStatus{ID: pod.ID, PodName: pod.Name, PodIP: pod.IP}
				if pod.IP == "" {
					continue
				}
				start := time.Now()
				err := c.memberStatus(ctx, pod, status)
				probeLatency.Observe(time.Since(start).Seconds())
				if err != nil {
					probeFailures.Inc()
					log.FromContext(ctx).Info("admin probe failed", "pod", pod.Name, "ip", pod.IP, "error", err.Error())
				}
			}
		})
	}
dispatch:
	for i := range pods {
		select {
		case <-ctx.Done():
			break dispatch
		case jobs <- i:
		}
	}
	close(jobs)
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return statuses, nil
}

func (c *ZKClient) memberStatus(ctx context.Context, pod PodRef, status *MemberStatus) error {
	port := c.adminPort
	if pod.AdminPort != nil {
		port = *pod.AdminPort
	}
	if port <= 0 {
		mode, epoch, err := c.fourLetterMode(ctx, pod.IP)
		status.Reachable = err == nil
		status.Role, status.Epoch = mode, epoch
		status.Synced = err == nil && (mode == "leader" || mode == "follower")
		return err
	}
	var zab struct {
		ID     int32  `json:"myid"`
		Leader bool   `json:"is_leader"`
		Phase  string `json:"zabstate"`
		Epoch  int64  `json:"zab_epoch"`
		Voting *bool  `json:"voting"`
	}
	if err := c.adminCommand(ctx, pod.IP, port, "zabstate", &zab); err != nil {
		return err
	}
	if zab.ID != pod.ID || zab.Phase != "broadcast" || zab.Voting == nil {
		return fmt.Errorf("member %d is not in Zab broadcast (myid=%d, phase=%q)", pod.ID, zab.ID, zab.Phase)
	}
	var leader struct {
		ID int32 `json:"leader_id"`
	}
	if err := c.adminCommand(ctx, pod.IP, port, "leader", &leader); err != nil {
		return err
	}
	if leader.ID <= 0 || zab.Leader != (leader.ID == zab.ID) {
		return fmt.Errorf("member %d has no consistent leader identity", pod.ID)
	}
	status.Role = "follower"
	if zab.Leader {
		status.Role = "leader"
	}
	status.Reachable, status.Synced = true, true
	status.Voting, status.LeaderID, status.Epoch = zab.Voting, leader.ID, zab.Epoch
	return nil
}

func (c *ZKClient) adminCommand(ctx context.Context, ip string, port int32, command string, out any) error {
	host := net.JoinHostPort(ip, strconv.Itoa(int(port)))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+host+"/commands/"+command, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("admin server returned %s", resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// fourLetterMode is the fallback when the AdminServer is disabled. The operator
// whitelists "srvr" by default; if a user removes it, role detection fails closed.
func (c *ZKClient) fourLetterMode(ctx context.Context, ip string) (string, int64, error) {
	dialer := net.Dialer{Timeout: adminTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip, "2181"))
	if err != nil {
		return "", 0, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline := time.Now().Add(adminTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return "", 0, err
	}
	if _, err := conn.Write([]byte("srvr\n")); err != nil {
		return "", 0, err
	}

	body, err := io.ReadAll(io.LimitReader(conn, 1<<20))
	if err != nil {
		return "", 0, err
	}
	var mode string
	var epoch int64
	var epochSeen bool
	for line := range strings.SplitSeq(string(body), "\n") {
		line = strings.TrimSpace(line)
		if value, ok := strings.CutPrefix(line, "Mode:"); ok {
			mode = strings.ToLower(strings.TrimSpace(value))
		}
		if value, ok := strings.CutPrefix(line, "Zxid:"); ok {
			zxid, err := strconv.ParseUint(strings.TrimPrefix(strings.TrimSpace(value), "0x"), 16, 64)
			if err == nil {
				epoch, epochSeen = int64(zxid>>32), true
			}
		}
	}
	if !epochSeen || mode == "" {
		return "", 0, fmt.Errorf("no Mode or Zxid in 4lw response")
	}
	return mode, epoch, nil
}

// AddMember adds exactly one voting member using the configuration version as a CAS token.
func (c *ZKClient) AddMember(ctx context.Context, member Member, version int64) error {
	return c.reconfig(ctx, []string{member.ServerLine()}, nil, version)
}

// RemoveMember removes exactly one member using the configuration version as a CAS token.
// leavingServers is a comma-separated list of server ids.
func (c *ZKClient) RemoveMember(ctx context.Context, id int32, version int64) error {
	return c.reconfig(ctx, nil, []string{strconv.FormatInt(int64(id), 10)}, version)
}

// ConfirmConfig requires an actual quorum write before a removed process can be stopped.
func (c *ZKClient) ConfirmConfig(ctx context.Context, version int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	const checkpoint = "/.zookeeper-operator-membership"
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		data := []byte(strconv.FormatInt(version, 16))
		_, err := c.conn.Create(checkpoint, data, 0, zk.AuthACL(zk.PermAll))
		if errors.Is(err, zk.ErrNodeExists) {
			_, err = c.conn.Set(checkpoint, data, -1)
		}
		done <- err
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-done:
		if err != nil {
			return err
		}
	}
	cfg, err := c.Config(ctx)
	if err != nil {
		return err
	}
	if cfg.Version != version {
		return fmt.Errorf("%w: confirmed version %x, observed %x", ErrConflict, version, cfg.Version)
	}
	return nil
}

func (c *ZKClient) reconfig(ctx context.Context, joining, leaving []string, version int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		_, err := c.conn.IncrementalReconfig(joining, leaving, version)
		done <- result{err: err}
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-done:
		if res.err == nil {
			return nil
		}
		if errors.Is(res.err, zk.ErrBadVersion) {
			return fmt.Errorf("%w: %v", ErrConflict, res.err)
		}
		return res.err
	}
}

func (c *ZKClient) get(ctx context.Context, path string) ([]byte, *zk.Stat, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	type result struct {
		data []byte
		stat *zk.Stat
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, stat, err := c.conn.Get(path)
		done <- result{data: data, stat: stat, err: err}
	}()
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case res := <-done:
		return res.data, res.stat, res.err
	}
}

// Close terminates the ZooKeeper session.
func (c *ZKClient) Close() error {
	if c.conn != nil {
		c.conn.Close()
	}
	return nil
}
