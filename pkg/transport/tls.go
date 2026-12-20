package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"os"
	"time"
)

const alpn = "pneumo/1"

// SelfSignedServerTLS creates an in-memory TLS server config for protocols
// that only need encryption (for example the local Tower control endpoint).
// It authenticates neither side; actor transport identity uses TLSFiles.
func SelfSignedServerTLS(nodeID, alpn string) (*tls.Config, error) {
	cert, err := selfSignedCert(nodeID)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{alpn},
		Certificates: []tls.Certificate{cert},
	}, nil
}

// TLSFiles optionally configures certificates. With no files, each node
// generates a self-signed certificate whose CN is its node ID. That mode
// encrypts traffic but does not authenticate peers. With CAFile, certificates
// must be signed by that CA and peer certificates are verified (mTLS).
type TLSFiles struct {
	CertFile string
	KeyFile  string
	CAFile   string
}

func buildTLS(nodeID string, files TLSFiles) (server, client *tls.Config, err error) {
	var cert tls.Certificate
	customCert := files.CertFile != "" || files.KeyFile != ""
	if customCert {
		if files.CertFile == "" || files.KeyFile == "" {
			return nil, nil, fmt.Errorf("transport: tls_cert and tls_key must be set together")
		}
		cert, err = tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
		if err != nil {
			return nil, nil, fmt.Errorf("transport: load certificate: %w", err)
		}
	} else {
		if files.CAFile != "" {
			return nil, nil, fmt.Errorf("transport: tls_ca requires tls_cert and tls_key; generated certificates are only for development")
		}
		cert, err = selfSignedCert(nodeID)
		if err != nil {
			return nil, nil, err
		}
	}

	server = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{alpn},
		Certificates: []tls.Certificate{cert},
	}
	client = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{alpn},
		Certificates: []tls.Certificate{cert},
	}

	if files.CAFile != "" {
		pemBytes, err := os.ReadFile(files.CAFile)
		if err != nil {
			return nil, nil, fmt.Errorf("transport: read CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, nil, fmt.Errorf("transport: no certificates found in %s", files.CAFile)
		}
		server.ClientCAs = pool
		server.ClientAuth = tls.RequireAndVerifyClientCert
		client.RootCAs = pool
		return server, client, nil
	}

	// Development mode: encryption without identity verification. The client
	// still presents a certificate so the server can read its node ID.
	server.ClientAuth = tls.RequireAnyClientCert
	client.InsecureSkipVerify = true //nolint:gosec // explicit development mode
	return server, client, nil
}

func selfSignedCert(nodeID string) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("transport: generate key: %w", err)
	}
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("transport: generate serial: %w", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: nodeID},
		DNSNames:              []string{nodeID},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("transport: create certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}
