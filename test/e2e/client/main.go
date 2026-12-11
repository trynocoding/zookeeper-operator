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
	mode := flag.String("mode", "check", "session, init, check, config, write, continuity, reject, peer, http or tcp-closed")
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
	conn, events, err := zk.Connect([]string{*endpoint}, 5*time.Second, zk.WithDialer(dial), zk.WithLogInfo(false))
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
	case "write", "continuity":
		writeWhileAvailable(conn, *mode == "continuity")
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

func writeWhileAvailable(conn *zk.Conn, readBack bool) {
	deadline := time.Now().Add(4 * time.Minute)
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
