// The e2e client runs inside the kind cluster and checks actual ZooKeeper
// sessions, reads and writes independently of the Operator's status.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/go-zookeeper/zk"
)

const testPath = "/e2e-client-data"

func main() {
	endpoint := flag.String("endpoint", "", "ZooKeeper host:port")
	caFile := flag.String("ca", "", "PEM CA bundle for a TLS connection")
	serverName := flag.String("name", "", "TLS server identity, if different from the endpoint host")
	mode := flag.String("mode", "check", "init, check, write or reject")
	flag.Parse()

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
	case "write":
		writeWhileAvailable(conn)
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
}

func writeWhileAvailable(conn *zk.Conn) {
	deadline := time.Now().Add(4 * time.Minute)
	lastWrite := time.Now()
	writes := 0
	for time.Now().Before(deadline) {
		_, err := conn.Set(testPath, []byte(strconv.Itoa(writes+1)), -1)
		if gap := time.Since(lastWrite); gap > 20*time.Second {
			log.Fatalf("gap between successful writes exceeded 20s (%s): %v", gap, err)
		}
		if err == nil {
			writes++
			lastWrite = time.Now()
			if _, err := os.Stat("/tmp/stop-writer"); err == nil {
				fmt.Println(writes)
				return
			}
		} else {
			log.Printf("transient write error: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	log.Fatal("writer did not receive a stop request")
}
