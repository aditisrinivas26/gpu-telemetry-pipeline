package mq

import (
	"context"
	"testing"
	"time"

	"gputelemetry/internal/tlsutil"
)

func TestBrokerMutualTLS(t *testing.T) {
	good, err := tlsutil.WriteTestPKI(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other, _ := tlsutil.WriteTestPKI(t.TempDir()) // a different CA
	srvCfg, err := tlsutil.Server(good, true)
	if err != nil {
		t.Fatal(err)
	}
	b := NewBroker()
	defer b.Close()
	s, err := ListenWith("127.0.0.1:0", b, ServerOptions{DefaultPartitions: 1, DefaultBufferSize: 8, TLS: srvCfg})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cli, _ := tlsutil.Client(good)
	c, err := DialTLS(s.Addr(), cli)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, _, err := c.Publish(ctx, "t", "k", []byte("v")); err != nil {
		t.Fatalf("mTLS publish: %v", err)
	}

	noCert := cli.Clone()
	noCert.Certificates = nil
	if c2, err := DialTLS(s.Addr(), noCert); err == nil {
		if _, _, err := c2.Publish(ctx, "t", "k", []byte("v")); err == nil {
			t.Fatal("client without a certificate was served")
		}
		c2.Close()
	}
	foreign, _ := tlsutil.Client(other)
	if c3, err := DialTLS(s.Addr(), foreign); err == nil {
		if _, _, err := c3.Publish(ctx, "t", "k", []byte("v")); err == nil {
			t.Fatal("client from a foreign CA was served")
		}
		c3.Close()
	}
	if c4, err := Dial(s.Addr()); err == nil {
		if _, _, err := c4.Publish(ctx, "t", "k", []byte("v")); err == nil {
			t.Fatal("plaintext client was served by a TLS broker")
		}
		c4.Close()
	}
}
