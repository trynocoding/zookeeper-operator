package ensemble

import (
	"bytes"
	"crypto/md5" //nolint:gosec // ZooKeeper's username/password SASL mechanism is DIGEST-MD5.
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

const (
	saslOpcode   = 102
	saslXID      = 1 // No other requests are in flight during the connect handshake.
	maxSASLFrame = 8192
	digestURI    = "zookeeper/zk-sasl-md5" // Matches ZooKeeperSaslServer.
)

// saslConn completes SASL on each new socket (including session resumes) before
// exposing the ConnectResponse to go-zookeeper. That client considers the session
// ready as soon as it sees this response, and does not implement the SASL opcode.
// go-zookeeper's connect handshake reads serially; only its first Read uses the
// socket this way. After the buffered ConnectResponse, I/O is passed through.
type saslConn struct {
	net.Conn
	username, password string
	initialized        bool
	connectResponse    []byte
}

func (c *saslConn) Read(p []byte) (int, error) {
	if !c.initialized {
		c.initialized = true
		frame, err := c.authenticate()
		c.password = ""
		c.username = ""
		if err != nil {
			_ = c.Conn.Close()
			return 0, err
		}
		c.connectResponse = frame
	}
	if len(c.connectResponse) > 0 {
		n := copy(p, c.connectResponse)
		c.connectResponse = c.connectResponse[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *saslConn) authenticate() ([]byte, error) {
	if err := c.Conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return nil, err
	}
	defer c.Conn.SetDeadline(time.Time{}) //nolint:errcheck // The caller owns subsequent socket deadlines.
	connectFrame, err := readSASLFrame(c.Conn)
	if err != nil {
		return nil, fmt.Errorf("reading ZooKeeper ConnectResponse: %w", err)
	}
	// ConnectResponse is protocolVersion, timeout, sessionId, passwd, readOnly.
	if len(connectFrame) < 4+20 {
		return nil, errors.New("short ZooKeeper ConnectResponse")
	}
	if binary.BigEndian.Uint64(connectFrame[12:20]) == 0 {
		return connectFrame, nil // Allow go-zookeeper to handle an expired session.
	}

	challenge, err := saslExchange(c.Conn, nil)
	if err != nil {
		return nil, err
	}
	var nonce [18]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	response, expected, err := digestMD5Response(string(challenge), c.username, c.password, hex.EncodeToString(nonce[:]))
	if err != nil {
		return nil, err
	}
	proof, err := saslExchange(c.Conn, []byte(response))
	if err != nil {
		return nil, err
	}
	if subtle.ConstantTimeCompare(proof, []byte("rspauth="+expected)) != 1 {
		return nil, errors.New("invalid ZooKeeper SASL server proof")
	}
	return connectFrame, nil
}

func saslExchange(conn net.Conn, token []byte) ([]byte, error) {
	request := binary.BigEndian.AppendUint32(nil, uint32(12+len(token)))
	request = binary.BigEndian.AppendUint32(request, saslXID)
	request = binary.BigEndian.AppendUint32(request, saslOpcode)
	request = binary.BigEndian.AppendUint32(request, uint32(len(token)))
	request = append(request, token...)
	if _, err := conn.Write(request); err != nil {
		return nil, fmt.Errorf("sending ZooKeeper SASL request: %w", err)
	}
	response, err := readSASLFrame(conn)
	if err != nil {
		return nil, fmt.Errorf("reading ZooKeeper SASL reply: %w", err)
	}
	// Skip the Jute length, then decode ReplyHeader (xid, zxid, error).
	if len(response) < 20 || binary.BigEndian.Uint32(response[4:8]) != saslXID {
		return nil, errors.New("unexpected ZooKeeper SASL reply header")
	}
	if status := int32(binary.BigEndian.Uint32(response[16:20])); status != 0 {
		return nil, fmt.Errorf("ZooKeeper rejected SASL authentication (code %d)", status)
	}
	if len(response) < 24 || binary.BigEndian.Uint32(response[20:24]) != uint32(len(response)-24) {
		return nil, errors.New("invalid ZooKeeper SASL reply token")
	}
	return response[24:], nil
}

func readSASLFrame(r io.Reader) ([]byte, error) {
	var length [4]byte
	if _, err := io.ReadFull(r, length[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(length[:])
	if size == 0 || size > maxSASLFrame {
		return nil, errors.New("invalid ZooKeeper SASL handshake frame length")
	}
	frame := make([]byte, 4+size)
	copy(frame, length[:])
	if _, err := io.ReadFull(r, frame[4:]); err != nil {
		return nil, err
	}
	return frame, nil
}

// digestMD5Response implements RFC 2831 auth (no negotiated security layer).
// ZooKeeper expects an ordinary ZooKeeper stream after SASL, optionally over TLS.
func digestMD5Response(challenge, username, password, cnonce string) (string, string, error) {
	values, ok := parseSASLChallenge(challenge)
	nonce, realm := values["nonce"], values["realm"]
	qop, hasQOP := values["qop"]
	// The JDK omits qop when only auth is offered (the RFC 2831 default).
	if !ok || nonce == "" || values["algorithm"] != "md5-sess" || (hasQOP && !offersAuthQOP(qop)) || values["charset"] != "utf-8" {
		return "", "", errors.New("unsupported ZooKeeper DIGEST-MD5 challenge")
	}
	const count = "00000001"
	userHash := md5.Sum([]byte(username + ":" + realm + ":" + password)) //nolint:gosec // RFC 2831.
	a1 := md5hex(string(userHash[:]) + ":" + nonce + ":" + cnonce)
	proof := func(prefix string) string {
		return md5hex(a1 + ":" + nonce + ":" + count + ":" + cnonce + ":auth:" + md5hex(prefix+":"+digestURI))
	}
	quote := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	response := fmt.Sprintf(`username="%s",realm="%s",nonce="%s",cnonce="%s",nc=%s,qop=auth,digest-uri="%s",response=%s,charset=utf-8`,
		quote.Replace(username), quote.Replace(realm), quote.Replace(nonce), cnonce, count, digestURI, proof("AUTHENTICATE"))
	return response, proof(""), nil
}

func md5hex(value string) string {
	sum := md5.Sum([]byte(value)) //nolint:gosec // RFC 2831.
	return hex.EncodeToString(sum[:])
}

func offersAuthQOP(list string) bool {
	for item := range strings.SplitSeq(list, ",") {
		if strings.TrimSpace(item) == "auth" {
			return true
		}
	}
	return false
}

func parseSASLChallenge(s string) (map[string]string, bool) {
	values := map[string]string{}
	for s != "" {
		key, tail, ok := strings.Cut(s, "=")
		key, tail = strings.TrimSpace(key), strings.TrimSpace(tail)
		if !ok || key == "" || strings.ContainsAny(key, ",\"\r\n") {
			return nil, false
		}
		if _, found := values[key]; found {
			return nil, false
		}
		var value string
		if strings.HasPrefix(tail, `"`) {
			var buf bytes.Buffer
			var closed bool
			tail = tail[1:]
			for tail != "" {
				ch := tail[0]
				tail = tail[1:]
				if ch == '"' {
					closed = true
					break
				}
				if ch == '\\' && tail != "" {
					ch, tail = tail[0], tail[1:]
				}
				if ch < 0x20 || ch == 0x7f {
					return nil, false
				}
				buf.WriteByte(ch)
			}
			if !closed {
				return nil, false
			}
			value, tail = buf.String(), strings.TrimSpace(tail)
			if tail != "" && tail[0] != ',' {
				return nil, false
			}
		} else if i := strings.IndexByte(tail, ','); i >= 0 {
			value, tail = strings.TrimSpace(tail[:i]), tail[i:]
		} else {
			value, tail = tail, ""
		}
		values[key] = value
		if tail == "" {
			break
		}
		s = strings.TrimSpace(tail[1:])
	}
	return values, true
}
