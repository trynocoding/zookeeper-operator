package ensemble

import (
	"context"
	"crypto/sha1" //nolint:gosec // ZooKeeper digest authentication requires SHA-1.
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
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
func Dial(ctx context.Context, endpoints []string, superUser string, adminPort int32) (*ZKClient, error) {
	if len(endpoints) == 0 {
		return nil, ErrUnavailable
	}
	conn, events, err := zk.Connect(endpoints, dialTimeout, zk.WithLogInfo(false))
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

// Client implements Client against a live ZooKeeper ensemble.
type ZKClient struct {
	conn      *zk.Conn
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
	for _, line := range strings.Split(raw, "\n") {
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
			// The config version is hexadecimal. Fall back to decimal for hand-written files.
			if v, err := strconv.ParseInt(value, 16, 64); err == nil {
				cfg.Version = v
			} else if v, err := strconv.ParseInt(value, 10, 64); err == nil {
				cfg.Version = v
			}
		case strings.HasPrefix(key, "server."):
			member, err := parseMember(key, value)
			if err != nil {
				return nil, err
			}
			cfg.Members = append(cfg.Members, member)
		}
	}
	if len(cfg.Members) == 0 {
		return nil, ErrNoDynamicConfig
	}
	sort.Slice(cfg.Members, func(i, j int) bool { return cfg.Members[i].ID < cfg.Members[j].ID })
	return cfg, nil
}

func parseMember(key, value string) (Member, error) {
	idText := strings.TrimPrefix(key, "server.")
	id, err := strconv.ParseInt(idText, 10, 32)
	if err != nil {
		return Member{}, fmt.Errorf("invalid server id %q: %w", idText, err)
	}

	address, clientPortText, _ := strings.Cut(value, ";")
	parts := strings.Split(address, ":")
	if len(parts) < 3 {
		return Member{}, fmt.Errorf("invalid server address %q", value)
	}
	member := Member{ID: int32(id), Host: parts[0], Role: "participant"}
	if q, err := strconv.ParseInt(parts[1], 10, 32); err == nil {
		member.QuorumPort = int32(q)
	}
	if e, err := strconv.ParseInt(parts[2], 10, 32); err == nil {
		member.ElectionPort = int32(e)
	}
	if len(parts) >= 4 && parts[3] != "" {
		member.Role = parts[3]
	}
	if clientPortText != "" {
		if p, err := strconv.ParseInt(clientPortText, 10, 32); err == nil {
			member.ClientPort = int32(p)
		}
	}
	return member, nil
}

// Status reads each pod's AdminServer /commands/srvr endpoint. The operator never relies
// on 4lw for control-plane decisions; the AdminServer is a structured HTTP interface.
func (c *ZKClient) Status(ctx context.Context, pods []PodRef) ([]MemberStatus, error) {
	statuses := make([]MemberStatus, 0, len(pods))
	for _, pod := range pods {
		status := MemberStatus{ID: pod.ID, PodName: pod.Name, PodIP: pod.IP}
		if pod.IP != "" {
			mode, err := c.adminMode(ctx, pod.IP)
			if err == nil {
				status.Reachable = true
				status.Role = mode
				status.Synced = mode == "leader" || mode == "follower" || mode == "observer"
			} else {
				log.FromContext(ctx).Info("admin probe failed", "pod", pod.Name, "ip", pod.IP, "error", err.Error())
			}
		}
		statuses = append(statuses, status)
	}
	return statuses, nil
}

func (c *ZKClient) adminMode(ctx context.Context, ip string) (string, error) {
	if c.adminPort <= 0 {
		return c.fourLetterMode(ctx, ip)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://%s:%d/commands/srvr", ip, c.adminPort), nil)
	if err != nil {
		return "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("admin server returned %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	// ZooKeeper 3.6+ AdminServer returns JSON by default. Older 4lw-style text is
	// still accepted as a fallback for hardened or custom images.
	var payload struct {
		ServerStats struct {
			ServerState string `json:"server_state"`
		} `json:"server_stats"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.ServerStats.ServerState != "" {
		return strings.ToLower(payload.ServerStats.ServerState), nil
	}
	for _, line := range strings.Split(string(body), "\n") {
		if mode, ok := strings.CutPrefix(strings.TrimSpace(line), "Mode:"); ok {
			return strings.ToLower(strings.TrimSpace(mode)), nil
		}
	}
	return "", fmt.Errorf("no server_state in admin response")
}

// fourLetterMode is the fallback when the AdminServer is disabled. The operator
// whitelists "srvr" by default; if a user removes it, role detection fails closed.
func (c *ZKClient) fourLetterMode(ctx context.Context, ip string) (string, error) {
	dialer := net.Dialer{Timeout: adminTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip, "2181"))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("srvr\n")); err != nil {
		return "", err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(deadline)
	} else {
		_ = conn.SetReadDeadline(time.Now().Add(adminTimeout))
	}
	body, err := io.ReadAll(io.LimitReader(conn, 1<<20))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(body), "\n") {
		if mode, ok := strings.CutPrefix(strings.TrimSpace(line), "Mode:"); ok {
			return strings.ToLower(strings.TrimSpace(mode)), nil
		}
	}
	return "", fmt.Errorf("no Mode in 4lw response")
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

func (c *ZKClient) reconfig(ctx context.Context, joining, leaving []string, version int64) error {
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
		if strings.Contains(strings.ToLower(res.err.Error()), "version") {
			return fmt.Errorf("%w: %v", ErrConflict, res.err)
		}
		return res.err
	}
}

func (c *ZKClient) get(ctx context.Context, path string) ([]byte, *zk.Stat, error) {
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
