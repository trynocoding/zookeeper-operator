// Command ensembleprobe exercises ZooKeeper using the fixed Go implementation.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	endpoints := strings.Split(os.Getenv("ZK_ENDPOINTS"), ",")
	dialEndpoints := endpoints[:2]
	fault := os.Getenv("ZK_FAULT_ENDPOINT")
	if fault != "" {
		dialEndpoints = []string{fault}
	}
	removeID := int32(3)
	if raw := os.Getenv("ZK_REMOVE_ID"); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return err
		}
		removeID = int32(id)
	}
	username, password := os.Getenv("ZK_USERNAME"), os.Getenv("ZK_PASSWORD")
	cert := os.Getenv("ZK_CA_FILE")
	var config *tls.Config
	if cert != "" {
		pem, err := os.ReadFile(cert)
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return errors.New("failed to read the test CA")
		}
		config = &tls.Config{RootCAs: roots, ServerName: os.Getenv("ZK_SERVER_NAME"), MinVersion: tls.VersionTLS12}
	}
	connect := func() (*ensemble.ZKClient, error) {
		if config != nil {
			return ensemble.DialSASL(ctx, dialEndpoints, username, password, 8080, config)
		}
		return ensemble.Dial(ctx, dialEndpoints, ensemble.SuperUserAuth(username, password), 8080, nil)
	}
	session, err := connect()
	if err != nil {
		return err
	}
	defer func() {
		if session != nil {
			_ = session.Close()
		}
	}()
	before, err := session.Config(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(ids(before), []int32{1, 2, 3}) {
		return fmt.Errorf("initial member IDs: %v", ids(before))
	}
	pods := make([]ensemble.PodRef, 0, len(endpoints))
	for ordinal, endpoint := range endpoints {
		ip, _, err := net.SplitHostPort(endpoint)
		if err != nil {
			return err
		}
		pods = append(pods, ensemble.PodRef{ID: int32(ordinal + 1), Name: fmt.Sprintf("zk%d", ordinal+1), IP: ip})
	}
	statuses, err := session.Status(ctx, pods)
	if err != nil {
		return err
	}
	leaders := 0
	for _, status := range statuses {
		if !status.Synced || status.Voting == nil || !*status.Voting {
			return fmt.Errorf("expected synchronized voter: %+v", status)
		}
		if status.Role == "leader" {
			leaders++
		}
	}
	if leaders != 1 {
		return fmt.Errorf("expected 1 leader, observed %d", leaders)
	}
	if config == nil {
		adminDisabled := int32(0)
		pod := pods[0]
		pod.AdminPort = &adminDisabled
		fallback, err := session.Status(ctx, []ensemble.PodRef{pod})
		if err != nil || !fallback[0].Synced || fallback[0].Voting != nil || fallback[0].LeaderID != 0 {
			return fmt.Errorf("4lw status=%+v (%v)", fallback, err)
		}
	}
	if err := session.ConfirmConfig(ctx, before.Version); err != nil {
		return err
	}
	if err := session.RemoveMember(ctx, removeID, before.Version+1); !errors.Is(err, ensemble.ErrConflict) {
		return fmt.Errorf("stale CAS should return conflict: %v", err)
	}
	current, err := session.Config(ctx)
	if err != nil || current.Version != before.Version {
		return fmt.Errorf("stale request changed config: %+v (%v)", current, err)
	}
	err = session.RemoveMember(ctx, removeID, before.Version)
	if fault != "" && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("expected deadline with committed reply withheld, got %v", err)
	}
	switch {
	case err == nil:
		fmt.Fprintln(os.Stderr, "Go reconfiguration reply received")
	case errors.Is(err, zk.ErrConnectionClosed), errors.Is(err, context.DeadlineExceeded):
		fmt.Fprintf(os.Stderr, "Go reconfiguration reply uncertain: %v\n", err)
	default:
		return err
	}
	_ = session.Close()
	session, err = connect()
	if err != nil {
		return err
	}
	after, err := session.Config(ctx)
	if err != nil {
		return err
	}
	expected := slices.DeleteFunc([]int32{1, 2, 3}, func(id int32) bool { return id == removeID })
	if !slices.Equal(ids(after), expected) || before.Version == after.Version {
		return fmt.Errorf("unexpected membership after removal: %+v", after)
	}
	if err := session.ConfirmConfig(ctx, after.Version); err != nil {
		return err
	}
	if config != nil {
		wrong := config.Clone()
		wrong.ServerName = "wrong-identity.invalid"
		client, err := ensemble.DialSASL(ctx, endpoints[:2], username, password, 8080, wrong)
		if err == nil {
			_ = client.Close()
			return errors.New("a wrong SNI or certificate identity must prevent the connection")
		}
	}
	fmt.Printf("members=3->2 config_version_changed=true stale_cas=Conflict quorum_confirmation=true admin_leaders=%d tls=%t forced_timeout=%t\n", leaders, config != nil, fault != "")
	return nil
}

func ids(cfg *ensemble.Config) []int32 {
	var ids []int32
	for _, member := range cfg.Members {
		ids = append(ids, member.ID)
	}
	return ids
}
