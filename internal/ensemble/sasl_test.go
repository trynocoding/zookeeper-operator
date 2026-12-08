package ensemble

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

func TestSASLConnAuthenticatesBeforeExposingEachSession(t *testing.T) {
	// A fresh wrapper is installed by the dialer both for new sessions and on
	// reconnect. Test the same protocol shape with different server nonces.
	for _, tc := range []struct {
		name, nonce string
		validProof  bool
	}{
		{"new session", "first-nonce", true},
		{"resumed session", "other-nonce", true},
		{"unverified server", "third-nonce", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const username, password = "super", "test-credential"
			client, server := net.Pipe()
			t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
			if err := server.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			frame := binary.BigEndian.AppendUint32(nil, 20)
			frame = binary.BigEndian.AppendUint32(frame, 0)    // protocol version
			frame = binary.BigEndian.AppendUint32(frame, 3000) // session timeout
			frame = binary.BigEndian.AppendUint64(frame, 0x42) // session ID
			frame = binary.BigEndian.AppendUint32(frame, 0)    // session passwd length
			result := make(chan error, 1)
			challenge := `realm="zk-sasl-md5",nonce="` + tc.nonce + `",charset=utf-8,algorithm=md5-sess`
			go func() { result <- serveSASLTest(server, frame, challenge, username, password, tc.validProof) }()
			conn := &saslConn{Conn: client, username: username, password: password}
			out := make([]byte, len(frame))
			_, err := io.ReadFull(conn, out[:4])
			if tc.validProof {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadFull(conn, out[4:]); err != nil || !bytes.Equal(out, frame) {
					t.Fatalf("connect frame was not passed through: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "server proof") {
				t.Fatalf("expected invalid server proof, got %v", err)
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func serveSASLTest(conn net.Conn, frame []byte, challenge, username, password string, validProof bool) error {
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	request, err := readSASLFrame(conn)
	if err != nil {
		return err
	}
	if len(request) != 16 || binary.BigEndian.Uint32(request[8:12]) != saslOpcode {
		return fmt.Errorf("unexpected initial SASL request")
	}
	reply := func(token string) error {
		b := binary.BigEndian.AppendUint32(nil, uint32(20+len(token)))
		b = binary.BigEndian.AppendUint32(b, saslXID)
		b = binary.BigEndian.AppendUint64(b, 0) // zxid
		b = binary.BigEndian.AppendUint32(b, 0) // status
		b = binary.BigEndian.AppendUint32(b, uint32(len(token)))
		_, err := conn.Write(append(b, token...))
		return err
	}
	if err := reply(challenge); err != nil {
		return err
	}
	request, err = readSASLFrame(conn)
	if err != nil {
		return err
	}
	if len(request) <= 16 {
		return fmt.Errorf("missing SASL response")
	}
	values, ok := parseSASLChallenge(string(request[16:]))
	if !ok || values["cnonce"] == "" {
		return fmt.Errorf("invalid client SASL response")
	}
	expected, proof, err := digestMD5Response(challenge, username, password, values["cnonce"])
	if err != nil || string(request[16:]) != expected {
		return fmt.Errorf("client did not authenticate with the test credentials")
	}
	if !validProof {
		proof = strings.Repeat("0", 32)
	}
	return reply("rspauth=" + proof)
}

func TestDigestMD5RejectsUnsupportedChallenges(t *testing.T) {
	for _, challenge := range []string{
		`realm="zk-sasl-md5",nonce="one",nonce="two",qop="auth",charset=utf-8,algorithm=md5-sess`,
		`nonce="one",qop="auth-int,auth-conf",charset=utf-8,algorithm=md5-sess`,
		`nonce="one`,
	} {
		if _, _, err := digestMD5Response(challenge, "super", "test-credential", "cnonce"); err == nil {
			t.Errorf("accepted challenge %q", challenge)
		}
	}
}

func TestDigestMD5KnownAnswer(t *testing.T) {
	// Captured from the JDK 17 DIGEST-MD5 SaslClient and SaslServer pair that
	// ZooKeeper's ZooKeeperSaslServer wraps, created with its service and server
	// name. The JDK omits qop from the challenge when only auth is offered.
	const (
		challenge = `realm="zk-sasl-md5",nonce="fHRORSPGNSYhKps0sUF9KIByVQN5OW2f9EmRMBMn",` +
			`charset=utf-8,algorithm=md5-sess`
		cnonce = "WQ2JJrWz4XT+7hEiBEZNVW12RllJ0lnG07VjM1Ga"
	)
	response, rspauth, err := digestMD5Response(challenge, "super", "test-credential", cnonce)
	if err != nil {
		t.Fatal(err)
	}
	want := `username="super",realm="zk-sasl-md5",nonce="fHRORSPGNSYhKps0sUF9KIByVQN5OW2f9EmRMBMn",` +
		`cnonce="WQ2JJrWz4XT+7hEiBEZNVW12RllJ0lnG07VjM1Ga",nc=00000001,qop=auth,` +
		`digest-uri="zookeeper/zk-sasl-md5",response=cfd10be89f627fcf30aa84e3b372f476,charset=utf-8`
	if response != want {
		t.Errorf("client response:\n got %s\nwant %s", response, want)
	}
	if want := "3a375f564d026d810e735d2db358aad6"; rspauth != want {
		t.Errorf("expected server proof %s, got %s", want, rspauth)
	}
}

// connectResponse builds the frame ZooKeeper sends when it establishes a session,
// including its four-byte length prefix.
func connectResponse(sessionID uint64) []byte {
	frame := binary.BigEndian.AppendUint32(nil, 37)
	frame = binary.BigEndian.AppendUint32(frame, 0) // protocol version
	frame = binary.BigEndian.AppendUint32(frame, 3000)
	frame = binary.BigEndian.AppendUint64(frame, sessionID)
	frame = binary.BigEndian.AppendUint32(frame, 16)
	frame = append(frame, make([]byte, 16)...) // session password
	return append(frame, 0)                    // not read-only
}

// saslReply builds the server's answer to a SASL request: ReplyHeader and token.
func saslReply(xid int32, status int32, token string) []byte {
	reply := binary.BigEndian.AppendUint32(nil, uint32(xid))
	reply = binary.BigEndian.AppendUint64(reply, 0) // zxid
	reply = binary.BigEndian.AppendUint32(reply, uint32(status))
	reply = binary.BigEndian.AppendUint32(reply, uint32(len(token)))
	return append(reply, token...)
}

// writeSASLFrame prefixes a payload with its length, as Jute does.
func writeSASLFrame(conn net.Conn, payload []byte) error {
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	_, err := conn.Write(append(frame, payload...))
	return err
}

func TestSASLConnFailsClosed(t *testing.T) {
	const challenge = `realm="zk-sasl-md5",nonce="failing-nonce",charset=utf-8,algorithm=md5-sess`
	// established sends the ConnectResponse and reads the client's first SASL request.
	established := func(conn net.Conn) error {
		if _, err := conn.Write(connectResponse(0x42)); err != nil {
			return err
		}
		_, err := readSASLFrame(conn)
		return err
	}
	// challenged also answers that request with a valid DIGEST-MD5 challenge.
	challenged := func(conn net.Conn) error {
		if err := established(conn); err != nil {
			return err
		}
		return writeSASLFrame(conn, saslReply(saslXID, 0, challenge))
	}
	for _, tc := range []struct {
		name  string
		serve func(net.Conn) error
		err   string
	}{
		{"short ConnectResponse", func(conn net.Conn) error {
			// A complete frame that stops before the session password.
			frame := connectResponse(0x42)[:20]
			binary.BigEndian.PutUint32(frame, 16)
			_, err := conn.Write(frame)
			return err
		}, "short ZooKeeper ConnectResponse"},
		{"rejected login", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, saslReply(saslXID, -124, ""))
		}, "rejected SASL authentication (code -124)"},
		{"unexpected xid", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, saslReply(7, 0, ""))
		}, "unexpected ZooKeeper SASL reply header"},
		{"short reply header", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, make([]byte, 8))
		}, "unexpected ZooKeeper SASL reply header"},
		{"truncated token", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, saslReply(saslXID, 0, strings.Repeat("x", 32))[:24])
		}, "invalid ZooKeeper SASL reply token"},
		{"empty frame", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, nil)
		}, "invalid ZooKeeper SASL handshake frame length"},
		{"oversize frame", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return binary.Write(conn, binary.BigEndian, uint32(maxSASLFrame+1))
		}, "invalid ZooKeeper SASL handshake frame length"},
		{"closed connection", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return conn.Close()
		}, "reading ZooKeeper SASL reply"},
		{"unsupported challenge", func(conn net.Conn) error {
			if err := established(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, saslReply(saslXID, 0, `nonce="n",qop="auth-conf",algorithm=md5-sess,charset=utf-8`))
		}, "unsupported ZooKeeper DIGEST-MD5 challenge"},
		{"forged server proof", func(conn net.Conn) error {
			if err := challenged(conn); err != nil {
				return err
			}
			if _, err := readSASLFrame(conn); err != nil {
				return err
			}
			return writeSASLFrame(conn, saslReply(saslXID, 0, "rspauth="+strings.Repeat("0", 32)))
		}, "invalid ZooKeeper SASL server proof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
			result := make(chan error, 1)
			go func() {
				_ = server.SetDeadline(time.Now().Add(5 * time.Second))
				result <- tc.serve(server)
			}()
			conn := &saslConn{Conn: client, username: "super", password: "test-credential"}
			buffer := make([]byte, 64)
			n, err := conn.Read(buffer)
			serveErr := <-result
			if err == nil || !strings.Contains(err.Error(), tc.err) || strings.Contains(err.Error(), "test-credential") {
				t.Fatalf("unexpected error %v (server: %v), want it to contain %q", err, serveErr, tc.err)
			}
			if n != 0 {
				t.Errorf("%d bytes of the session were exposed before authentication succeeded", n)
			}
			_ = client.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if _, err := client.Write([]byte("x")); err == nil {
				t.Error("the socket stayed open after a failed SASL exchange")
			}
		})
	}
}

func TestSASLConnPassesThroughExpiredSession(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	frame := connectResponse(0)
	go func() {
		// ZooKeeper closes the socket of a session it cannot resume. The client must
		// hand that response to go-zookeeper instead of starting SASL on a dead socket.
		_, _ = server.Write(frame)
		_ = server.Close()
	}()
	conn := &saslConn{Conn: client, username: "super", password: "test-credential"}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, frame) {
		t.Fatalf("the expired session response was not passed through: %v", err)
	}
}

func TestDialSASLRequiresCredentials(t *testing.T) {
	for _, credentials := range [][2]string{{"", "test-credential"}, {"super", ""}} {
		if _, err := DialSASL(t.Context(), []string{"127.0.0.1:1"}, credentials[0], credentials[1], 0, nil); err == nil || !strings.Contains(err.Error(), "missing ZooKeeper SASL credentials") {
			t.Errorf("missing credentials produced %v", err)
		}
	}
}

// saslListener starts a fake ZooKeeper listener, with TLS when requested, and
// returns the client configuration that trusts it.
func saslListener(t *testing.T, useTLS bool) (net.Listener, *tls.Config) {
	t.Helper()
	if !useTLS {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		return listener, nil
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return listener, &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

func TestDialSASLAuthenticatesOverPlainAndTLSSockets(t *testing.T) {
	const challenge = `realm="zk-sasl-md5",nonce="dial-nonce",charset=utf-8,algorithm=md5-sess`
	for _, transport := range []string{"tcp", "tls"} {
		t.Run(transport, func(t *testing.T) {
			listener, tlsConfig := saslListener(t, transport == "tls")
			result := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					result <- err
					return
				}
				defer conn.Close()
				// go-zookeeper writes its ConnectRequest before its first Read.
				if _, err := readSASLFrame(conn); err != nil {
					result <- err
					return
				}
				if err := serveSASLTest(conn, connectResponse(0x42), challenge, "super", "test-credential", true); err != nil {
					result <- err
					return
				}
				// Only an authenticated client can reach this point. Answer its pings and
				// its session close the way ZooKeeper does; the next read fails once it leaves.
				for {
					request, err := readSASLFrame(conn)
					if err != nil {
						result <- nil
						return
					}
					xid := int32(binary.BigEndian.Uint32(request[4:8]))
					if err := writeSASLFrame(conn, saslReply(xid, 0, "")[:16]); err != nil {
						result <- err
						return
					}
					if int32(binary.BigEndian.Uint32(request[8:12])) == -11 { // close session
						result <- conn.Close()
						return
					}
				}
			}()
			client, err := dial(t.Context(), []string{listener.Addr().String()}, "", "super", "test-credential", 0, tlsConfig)
			if err != nil {
				t.Fatalf("the SASL session was not established: %v", err)
			}
			_ = client.Close()
			if err := <-result; err != nil {
				t.Fatalf("fake server: %v", err)
			}
		})
	}
}
