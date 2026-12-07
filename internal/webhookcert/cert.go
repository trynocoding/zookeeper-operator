// Package webhookcert manages the webhook PKI independently of the operator manager.
package webhookcert

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"time"
)

const (
	CAKey     = "ca.key"
	CACert    = "ca.crt"
	clockSkew = 5 * time.Minute
)

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func parsePEM(data []byte) ([]*x509.Certificate, error) {
	const begin = "-----BEGIN CERTIFICATE-----"
	const end = "-----END CERTIFICATE-----"
	var certs []*x509.Certificate
	for data = bytes.TrimSpace(data); len(data) > 0; data = bytes.TrimSpace(data) {
		if !bytes.HasPrefix(data, []byte(begin)) {
			return nil, errors.New("expected a PEM certificate")
		}
		// pem.Decode searches past malformed blocks. Bound it to this block
		// so a later valid root cannot hide a malformed entry in a trust bundle.
		boundary := bytes.Index(data, []byte(end))
		if boundary < len(begin) || bytes.Contains(data[len(begin):boundary], []byte("-----BEGIN")) {
			return nil, errors.New("invalid PEM certificate boundary")
		}
		boundary += len(end)
		block, rest := pem.Decode(data[:boundary])
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(rest) != 0 {
			return nil, errors.New("invalid PEM certificate")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, err
		}
		certs = append(certs, cert)
		data = data[boundary:]
	}
	return certs, nil
}

func parseOne(data []byte) (*x509.Certificate, error) {
	certs, err := parsePEM(data)
	if err != nil {
		return nil, err
	}
	if len(certs) != 1 {
		return nil, errors.New("expected exactly one certificate")
	}
	return certs[0], nil
}

// NotAfter reads the expiry of a single certificate, for metrics on the mounted files.
func NotAfter(data []byte) (time.Time, error) {
	cert, err := parseOne(data)
	if err != nil {
		return time.Time{}, err
	}
	return cert.NotAfter, nil
}

func checkRoot(cert *x509.Certificate, now time.Time) error {
	if !cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign == 0 || !bytes.Equal(cert.RawIssuer, cert.RawSubject) || cert.CheckSignatureFrom(cert) != nil {
		return errors.New("expected a self-signed signing CA")
	}
	if now.Before(cert.NotBefore) || !now.Before(cert.NotAfter) {
		return errors.New("signing CA is not currently valid")
	}
	return nil
}

func loadAuthority(data map[string][]byte, now time.Time) (authority, error) {
	pair, err := tls.X509KeyPair(data[CACert], data[CAKey])
	if err != nil {
		return authority{}, fmt.Errorf("load signing key pair: %w", err)
	}
	cert, err := parseOne(data[CACert])
	if err != nil {
		return authority{}, err
	}
	if err := checkRoot(cert, now); err != nil {
		return authority{}, err
	}
	key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		return authority{}, errors.New("expected an ECDSA P-256 signing key")
	}
	return authority{cert: cert, key: key}, nil
}

func checkBundle(bundle []byte, ca *x509.Certificate) error {
	certs, err := parsePEM(bundle)
	if err != nil {
		return fmt.Errorf("parse caBundle: %w", err)
	}
	for _, cert := range certs {
		if cert.Equal(ca) {
			return nil
		}
	}
	return errors.New("caBundle does not contain the signing CA; refusing to change trust or serving credentials")
}

func newKeyPair(template, parent *x509.Certificate, signingKey *ecdsa.PrivateKey) (crt, key []byte, err error) {
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	if signingKey == nil {
		signingKey = private
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, err
	}
	template.SerialNumber = serial.Add(serial, big.NewInt(1))
	der, err := x509.CreateCertificate(rand.Reader, template, parent, private.Public(), signingKey)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), nil
}

// NewRootMaterial generates independent replacement material for an offline,
// administrator-coordinated root rotation. It does not touch the cluster.
func (o Options) NewRootMaterial(now time.Time) (map[string][]byte, error) {
	if err := o.Policy.Validate(); err != nil {
		return nil, err
	}
	root, err := newCA(o.host(), now, o.Policy.caLifetime())
	if err != nil {
		return nil, err
	}
	ca, err := loadAuthority(root, now)
	if err != nil {
		return nil, err
	}
	leaf, err := ca.sign(o.host(), root[CACert], now, o.Policy.leafLifetime())
	if err != nil {
		return nil, err
	}
	leaf[CAKey] = root[CAKey]
	return leaf, nil
}

func newCA(host string, now time.Time, lifetime time.Duration) (map[string][]byte, error) {
	start := now.Add(-clockSkew).UTC().Truncate(time.Second)
	tmpl := &x509.Certificate{
		Subject:   pkix.Name{CommonName: "ZooKeeper Operator webhook CA for " + host},
		NotBefore: start, NotAfter: start.Add(lifetime),
		IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	crt, key, err := newKeyPair(tmpl, tmpl, nil)
	return map[string][]byte{CACert: crt, CAKey: key}, err
}

func (a authority) sign(host string, caPEM []byte, now time.Time, lifetime time.Duration) (map[string][]byte, error) {
	start := now.Add(-clockSkew).UTC().Truncate(time.Second)
	if start.Before(a.cert.NotBefore) {
		start = a.cert.NotBefore
	}
	end := start.Add(lifetime)
	if a.cert.NotAfter.Before(end) {
		return nil, fmt.Errorf("signing CA expires too soon to issue a full %d-day serving certificate; rotate the CA or shorten the serving validity policy", lifetime/day)
	}
	tmpl := &x509.Certificate{
		NotBefore: start, NotAfter: end, DNSNames: []string{host},
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	crt, key, err := newKeyPair(tmpl, a.cert, a.key)
	if err != nil {
		return nil, err
	}
	data := map[string][]byte{CACert: caPEM, "tls.crt": crt, "tls.key": key}
	if _, err := checkLeaf(data, a.cert, host, now); err != nil {
		return nil, fmt.Errorf("validate newly signed certificate: %w", err)
	}
	return data, nil
}

func checkLeaf(data map[string][]byte, ca *x509.Certificate, host string, now time.Time) (*x509.Certificate, error) {
	publicCA, err := parseOne(data[CACert])
	if err != nil {
		return nil, fmt.Errorf("read serving Secret CA: %w", err)
	}
	if !ca.Equal(publicCA) {
		return nil, errors.New("serving Secret CA does not match the signing CA")
	}
	if _, err := tls.X509KeyPair(data["tls.crt"], data["tls.key"]); err != nil {
		return nil, fmt.Errorf("load serving key pair: %w", err)
	}
	leaf, err := parseOne(data["tls.crt"])
	if err != nil {
		return nil, err
	}
	if leaf.IsCA || leaf.NotBefore.Before(ca.NotBefore) || leaf.NotAfter.After(ca.NotAfter) || !leaf.NotAfter.After(leaf.NotBefore) {
		return nil, errors.New("serving certificate has invalid constraints or validity bounds")
	}
	if !slices.Contains(leaf.DNSNames, host) {
		return nil, fmt.Errorf("serving certificate does not contain the exact Service SAN %q", host)
	}
	// Check an expired leaf's chain and identity at a time when it was valid;
	// expiry alone is recoverable, unlike a wrong CA, identity, or key pair.
	verifyTime := now
	if now.After(leaf.NotAfter) {
		verifyTime = leaf.NotAfter
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: host, CurrentTime: verifyTime}); err != nil {
		return nil, fmt.Errorf("verify serving certificate: %w", err)
	}
	return leaf, nil
}
