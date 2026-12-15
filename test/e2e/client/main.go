// The e2e client runs inside the kind cluster and checks actual ZooKeeper
// sessions, reads and writes independently of the Operator's status.
package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/go-zookeeper/zk"
)

const testPath = "/e2e-client-data"

func main() {
	endpoint := flag.String("endpoint", "", "ZooKeeper host:port")
	caFile := flag.String("ca", "", "PEM CA bundle for a TLS connection")
	serverName := flag.String("name", "", "TLS server identity, if different from the endpoint host")
	mode := flag.String("mode", "check", "session, init, check, config, write, continuity, lifecycle, reject, peer, http or tcp-closed")
	writerTimeout := flag.Duration("writer-timeout", 10*time.Minute, "maximum time to wait for the writer stop signal")
	flag.Parse()

	switch *mode {
	case "http":
		getHTTP(*endpoint)
		return
	case "tcp-closed":
		conn, err := net.DialTimeout("tcp", *endpoint, 2*time.Second)
		if err == nil {
			conn.Close()
			log.Fatal("unexpectedly connected")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			log.Fatalf("expected connection refused, got %v", err)
		}
		return
	}

	dial := net.DialTimeout
	if *caFile != "" {
		ca, err := os.ReadFile(*caFile)
		if err != nil {
			log.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(ca) {
			log.Fatal("no CA certificates in bundle")
		}
		config := &tls.Config{RootCAs: roots, ServerName: *serverName, MinVersion: tls.VersionTLS12}
		dial = func(network, address string, timeout time.Duration) (net.Conn, error) {
			return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, network, address, config)
		}
	}
	if *mode == "peer" {
		if *caFile == "" {
			log.Fatal("peer mode requires a CA bundle")
		}
		conn, err := dial("tcp", *endpoint, 5*time.Second)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		fmt.Printf("%x\n", sha256.Sum256(conn.(*tls.Conn).ConnectionState().PeerCertificates[0].Raw))
		return
	}
	sessionTimeout := 5 * time.Second
	if *mode == "lifecycle" {
		sessionTimeout = 25 * time.Second
	}
	conn, events, err := zk.Connect([]string{*endpoint}, sessionTimeout, zk.WithDialer(dial), zk.WithLogInfo(false))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	deadline := time.After(6 * time.Second)
	waiting := true
	for waiting {
		select {
		case event, ok := <-events:
			if !ok {
				log.Fatal("ZooKeeper closed the events channel")
			}
			waiting = event.State != zk.StateHasSession
		case <-deadline:
			if *mode == "reject" {
				return
			}
			log.Fatal("no ZooKeeper session established")
		}
	}

	switch *mode {
	case "session":
		return
	case "reject":
		log.Fatal("unexpectedly established a ZooKeeper session")
	case "init":
		if _, err := conn.Create(testPath, []byte("0"), 0, zk.WorldACL(zk.PermAll)); err != nil {
			log.Fatal(err)
		}
	case "check":
		value, _, err := conn.Get(testPath)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := strconv.Atoi(string(value)); err != nil {
			log.Fatalf("unexpected persisted value %q", value)
		}
		fmt.Println(string(value))
	case "config":
		value, _, err := conn.Get("/zookeeper/config")
		if err != nil {
			log.Fatal(err)
		}
		fmt.Print(string(value))
	case "lifecycle":
		checkLifecycle(conn, events, *endpoint, *writerTimeout)
	case "write", "continuity":
		writeWhileAvailable(conn, *mode == "continuity", *writerTimeout)
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
}

func getHTTP(url string) {
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		log.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		log.Fatal(response.Status)
	}
	if _, err := io.Copy(os.Stdout, response.Body); err != nil {
		log.Fatal(err)
	}
}

func writeWhileAvailable(conn *zk.Conn, readBack bool, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	lastWrite := time.Now()
	writes, errors := 0, 0
	var maxGap time.Duration
	for time.Now().Before(deadline) {
		value := strconv.Itoa(writes + 1)
		_, err := conn.Set(testPath, []byte(value), -1)
		if err == nil && readBack {
			var actual []byte
			actual, _, err = conn.Get(testPath)
			if err == nil && string(actual) != value {
				log.Fatalf("unexpected value after write: got %q, want %q", actual, value)
			}
		}
		gap := time.Since(lastWrite)
		if gap > 20*time.Second {
			log.Fatalf("gap between successful writes exceeded 20s (%s): %v", gap, err)
		}
		if err == nil {
			writes++
			lastWrite = time.Now()
			maxGap = max(maxGap, gap)
			if _, err := os.Stat("/tmp/stop-writer"); err == nil {
				if readBack {
					log.Printf("successful write/read cycles=%d, max gap=%s, transient operation errors=%d", writes, maxGap, errors)
				}
				fmt.Println(writes)
				return
			}
		} else {
			errors++
			log.Printf("transient write error: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	log.Fatal("writer did not receive a stop request")
}

// Arm a one-shot watch before any disruption. Trigger it only after the last
// successful write so a new session or a lost watch cannot pass unnoticed.
func checkLifecycle(conn *zk.Conn, events <-chan zk.Event, endpoint string, timeout time.Duration) {
	const path = "/e2e-session"
	id := conn.SessionID()
	if _, err := conn.Create(path, nil, zk.FlagEphemeral, zk.WorldACL(zk.PermAll)); err != nil {
		log.Fatal(err)
	}
	_, initial, watch, err := conn.GetW(path)
	if err != nil || initial.EphemeralOwner != id || id == 0 {
		log.Fatalf("invalid ephemeral owner at startup: session=%x stat=%v err=%v", id, initial, err)
	}
	log.Printf("session=%x watch armed", id)
	go func() {
		for event := range events {
			if event.Type == zk.EventSession {
				log.Printf("session state=%s server=%s", event.State, event.Server)
				if event.State == zk.StateExpired {
					log.Fatal("session expired")
				}
			}
		}
	}()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		sampleConnections(endpoint, stop)
	}()
	writeWhileAvailable(conn, true, timeout)
	close(stop)
	<-done
	stat, err := conn.Set(path, []byte("done"), initial.Version)
	if err != nil || conn.SessionID() != id || stat.EphemeralOwner != id || stat.Czxid != initial.Czxid {
		log.Fatalf("session or ephemeral node changed: session=%x stat=%v err=%v", conn.SessionID(), stat, err)
	}
	select {
	case event, ok := <-watch:
		if !ok || event.Err != nil || event.Type != zk.EventNodeDataChanged || event.Path != path {
			log.Fatalf("unexpected watch event: %+v", event)
		}
		log.Printf("session=%x ephemeral owner and watch verified", id)
	case <-time.After(10 * time.Second):
		log.Fatal("watch did not fire after disruptions")
	}
}

// Sample fresh TCP connections independently of the long-lived session.
// A successful handshake alone does not establish ZooKeeper availability.
func sampleConnections(endpoint string, stop <-chan struct{}) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	attempts, failures := 0, 0
	for {
		select {
		case <-stop:
			log.Printf("fresh TCP attempts=%d failures=%d", attempts, failures)
			return
		case <-ticker.C:
			attempts++
			c, err := net.DialTimeout("tcp", endpoint, time.Second)
			if err != nil {
				failures++
				log.Printf("fresh TCP failure: %v", err)
				continue
			}
			c.Close()
		}
	}
}
