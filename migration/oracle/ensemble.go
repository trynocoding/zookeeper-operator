package main

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

type operation struct {
	Name   string       `json:"op"`
	Raw    *string      `json:"raw_b64"`
	Member *memberInput `json:"member"`
}

type memberInput struct {
	ID           int32  `json:"id"`
	Host         string `json:"host_b64"`
	Role         string `json:"role_b64"`
	QuorumPort   int32  `json:"quorum_port"`
	ElectionPort int32  `json:"election_port"`
	ClientPort   int32  `json:"client_port"`
	ClientHost   string `json:"client_host_b64"`
}

type memberResult struct {
	ID           int32  `json:"id"`
	Host         []byte `json:"host_b64"`
	Role         []byte `json:"role_b64"`
	QuorumPort   int32  `json:"quorum_port"`
	ElectionPort int32  `json:"election_port"`
	ClientPort   int32  `json:"client_port"`
	ClientHost   []byte `json:"client_host_b64"`
	ServerLine   []byte `json:"server_line_b64"`
}

type configResult struct {
	Raw     []byte         `json:"raw_b64"`
	Version string         `json:"version"`
	Members []memberResult `json:"members"`
}

type parseError struct {
	Kind    string `json:"kind"`
	Message []byte `json:"message_b64"`
}

type operationResult struct {
	Config     *configResult `json:"config,omitempty"`
	ServerLine []byte        `json:"server_line_b64,omitempty"`
	Error      *parseError   `json:"error,omitempty"`
}

func evaluateEnsemble(raw []byte) (operationResult, error) {
	var op operation
	if err := decodeJSON(raw, &op); err != nil {
		return operationResult{}, err
	}
	switch op.Name {
	case "parse_config":
		if op.Raw == nil || op.Member != nil {
			return operationResult{}, errors.New("parse_config requires raw_b64 and takes no member")
		}
		input, err := decodeBytes("raw_b64", *op.Raw)
		if err != nil {
			return operationResult{}, err
		}
		return parseConfig(input)
	case "server_line":
		if op.Member == nil || op.Raw != nil {
			return operationResult{}, errors.New("server_line requires a member and takes no raw_b64")
		}
		member, err := op.Member.ensembleMember()
		if err != nil {
			return operationResult{}, err
		}
		return operationResult{ServerLine: []byte(member.ServerLine())}, nil
	default:
		return operationResult{}, fmt.Errorf("unknown op %q", op.Name)
	}
}

func (m memberInput) ensembleMember() (ensemble.Member, error) {
	member := ensemble.Member{ID: m.ID, QuorumPort: m.QuorumPort, ElectionPort: m.ElectionPort, ClientPort: m.ClientPort}
	for _, field := range []struct {
		name, encoded string
		target        *string
	}{
		{"host_b64", m.Host, &member.Host},
		{"role_b64", m.Role, &member.Role},
		{"client_host_b64", m.ClientHost, &member.ClientHost},
	} {
		decoded, err := decodeBytes(field.name, field.encoded)
		if err != nil {
			return ensemble.Member{}, err
		}
		*field.target = decoded
	}
	return member, nil
}

func decodeBytes(field, encoded string) (string, error) {
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || base64.StdEncoding.EncodeToString(decoded) != encoded {
		return "", fmt.Errorf("%s must be canonical standard Base64", field)
	}
	return string(decoded), nil
}

func parseConfig(input string) (operationResult, error) {
	cfg, err := ensemble.ParseConfig(input)
	if err != nil {
		kind, classifyErr := classifyParseError(err)
		if classifyErr != nil {
			return operationResult{}, classifyErr
		}
		return operationResult{Error: &parseError{Kind: kind, Message: []byte(err.Error())}}, nil
	}
	result := &configResult{Raw: []byte(cfg.Raw), Version: strconv.FormatInt(cfg.Version, 10), Members: make([]memberResult, 0, len(cfg.Members))}
	for _, member := range cfg.Members {
		result.Members = append(result.Members, memberResult{
			ID: member.ID, Host: []byte(member.Host), Role: []byte(member.Role), QuorumPort: member.QuorumPort,
			ElectionPort: member.ElectionPort, ClientPort: member.ClientPort, ClientHost: []byte(member.ClientHost),
			ServerLine: []byte(member.ServerLine()),
		})
	}
	return operationResult{Config: result}, nil
}

func classifyParseError(err error) (string, error) {
	if errors.Is(err, ensemble.ErrNoDynamicConfig) {
		return "no_dynamic_config", nil
	}
	message := err.Error()
	if strings.HasPrefix(message, "server ") {
		_, message, _ = strings.Cut(message, ": ")
	}
	// The Go baseline surfaces one sentinel and otherwise exposes message prefixes.
	for _, category := range []struct{ prefix, kind string }{
		{"invalid ZooKeeper configuration version ", "invalid_config_version"},
		{"duplicate ZooKeeper member id ", "duplicate_member_id"},
		{"invalid server id ", "invalid_member_id"},
		{"invalid server address ", "invalid_server_address"},
		{"invalid port ", "invalid_port"},
		{"invalid role ", "invalid_role"},
	} {
		if strings.HasPrefix(message, category.prefix) {
			return category.kind, nil
		}
	}
	return "", fmt.Errorf("unclassified Go parser error: %w", err)
}
