// Package tlsutil builds the TLS configurations used for the pipeline's
// internal traffic (streamer/collector <-> broker, broker standby ->
// leader, collector -> api, api standby -> api leader) from a certificate,
// key and CA bundle - typically one cert-manager Secret mounted into every
// pod. With a CA configured, both sides authenticate each other (mutual
// TLS); that is what makes the internal ingest endpoint authenticated.
package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// DefaultServerName is the name clients verify the server certificate
// against. Internal peers are addressed by pod IP or Service DNS name, both
// of which vary; verifying one fixed SAN that every internal certificate
// carries keeps verification strict without per-pod certificates.
const DefaultServerName = "gpu-telemetry.internal"

// Files names the PEM inputs. Empty CertFile means TLS is off.
type Files struct {
	CertFile, KeyFile, CAFile string
	ServerName                string
}

// Enabled reports whether TLS is configured.
func (f Files) Enabled() bool { return f.CertFile != "" }

func (f Files) load() (tls.Certificate, *x509.CertPool, error) {
	if f.KeyFile == "" {
		return tls.Certificate{}, nil, errors.New("tls: --tls-key-file is required with --tls-cert-file")
	}
	cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("tls: load key pair: %w", err)
	}
	var pool *x509.CertPool
	if f.CAFile != "" {
		pem, err := os.ReadFile(f.CAFile)
		if err != nil {
			return tls.Certificate{}, nil, fmt.Errorf("tls: read CA: %w", err)
		}
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return tls.Certificate{}, nil, errors.New("tls: CA file has no certificates")
		}
	}
	return cert, pool, nil
}

// Server returns a server config. requireClientCert selects mutual TLS
// (RequireAndVerifyClientCert, used by the broker); otherwise client certs
// are verified if presented (VerifyClientCertIfGiven, used by the api, so
// kubelet probes and public clients still connect - the ingest endpoint then
// checks for a verified client certificate itself).
func Server(f Files, requireClientCert bool) (*tls.Config, error) {
	if !f.Enabled() {
		return nil, nil
	}
	cert, pool, err := f.load()
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if pool != nil {
		cfg.ClientCAs = pool
		if requireClientCert {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	}
	return cfg, nil
}

// Client returns a client config presenting the same certificate (for
// mutual TLS) and verifying the server against the CA and ServerName.
func Client(f Files) (*tls.Config, error) {
	if !f.Enabled() {
		return nil, nil
	}
	cert, pool, err := f.load()
	if err != nil {
		return nil, err
	}
	name := f.ServerName
	if name == "" {
		name = DefaultServerName
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, ServerName: name, MinVersion: tls.VersionTLS12}, nil
}

// RegisterFlags adds the shared --tls-* flags to fs and returns the Files
// they fill in.
func RegisterFlags(fs interface {
	StringVar(p *string, name, value, usage string)
}) *Files {
	f := &Files{}
	fs.StringVar(&f.CertFile, "tls-cert-file", "", "PEM certificate for internal TLS (enables TLS on broker RPC, api HTTP and replication; also presented as the client certificate for mutual TLS)")
	fs.StringVar(&f.KeyFile, "tls-key-file", "", "PEM private key for --tls-cert-file")
	fs.StringVar(&f.CAFile, "tls-ca-file", "", "PEM CA bundle: verifies peers, and makes servers require (broker) or accept (api) client certificates")
	fs.StringVar(&f.ServerName, "tls-server-name", DefaultServerName, "name verified in server certificates (a SAN every internal certificate carries)")
	return f
}
