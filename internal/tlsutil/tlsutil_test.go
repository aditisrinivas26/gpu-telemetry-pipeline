package tlsutil

import (
	"crypto/tls"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigs(t *testing.T) {
	if cfg, err := Server(Files{}, true); cfg != nil || err != nil {
		t.Fatal("disabled TLS should give nil config")
	}
	f, err := WriteTestPKI(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv, err := Server(f, true)
	if err != nil || srv.ClientAuth != tls.RequireAndVerifyClientCert || srv.ClientCAs == nil || srv.MinVersion != tls.VersionTLS12 {
		t.Fatalf("mutual-TLS server config: %+v %v", srv, err)
	}
	api, _ := Server(f, false)
	if api.ClientAuth != tls.VerifyClientCertIfGiven {
		t.Fatalf("api server must accept, not require, client certs: %v", api.ClientAuth)
	}
	noCA := f
	noCA.CAFile = ""
	if plain, _ := Server(noCA, true); plain.ClientAuth != tls.NoClientCert {
		t.Fatal("without a CA there is nothing to verify client certs against")
	}
	cli, err := Client(f)
	if err != nil || cli.ServerName != DefaultServerName || len(cli.Certificates) != 1 || cli.RootCAs == nil {
		t.Fatalf("client config: %+v %v", cli, err)
	}
	f.ServerName = "custom.internal"
	if cli, _ := Client(f); cli.ServerName != "custom.internal" {
		t.Fatal("server name override ignored")
	}
}

func TestBadInputs(t *testing.T) {
	dir := t.TempDir()
	f, _ := WriteTestPKI(dir)
	if _, err := Server(Files{CertFile: f.CertFile}, true); err == nil {
		t.Error("missing key accepted")
	}
	bad := filepath.Join(dir, "bad.pem")
	_ = os.WriteFile(bad, []byte("not a cert"), 0o600)
	if _, err := Client(Files{CertFile: f.CertFile, KeyFile: f.KeyFile, CAFile: bad}); err == nil {
		t.Error("CA file without certificates accepted")
	}
	if _, err := Client(Files{CertFile: f.CertFile, KeyFile: f.KeyFile, CAFile: filepath.Join(dir, "missing")}); err == nil {
		t.Error("missing CA file accepted")
	}
	if _, err := Server(Files{CertFile: bad, KeyFile: bad}, false); err == nil {
		t.Error("garbage key pair accepted")
	}
}

func TestRegisterFlags(t *testing.T) {
	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	f := RegisterFlags(fs)
	if err := fs.Parse([]string{"--tls-cert-file=c", "--tls-key-file=k", "--tls-ca-file=a"}); err != nil {
		t.Fatal(err)
	}
	if !f.Enabled() || f.CertFile != "c" || f.KeyFile != "k" || f.CAFile != "a" || f.ServerName != DefaultServerName {
		t.Fatalf("%+v", f)
	}
}
