package apiha

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/ha"
	"gputelemetry/internal/store"
	"gputelemetry/internal/tlsutil"
)

type replica struct {
	node *Node
	st   *store.MemoryStore
	http *http.Server
	url  string
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// startReplicas runs api replicas on 127.0.0.1, each with its own HTTP and
// replication ports (HTTPAddrFor maps between them; in-cluster every pod
// uses the same port on its own IP).
func startReplicas(t *testing.T, ids []string, files tlsutil.Files) (*ha.ManualLease, map[string]*replica) {
	t.Helper()
	lease := ha.NewManualLease()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srvTLS, _ := tlsutil.Server(files, false)
	cliTLS, _ := tlsutil.Client(files)
	out := map[string]*replica{}
	httpFor := map[string]string{} // replication addr -> http addr
	var mu sync.Mutex
	for _, id := range ids {
		st := store.NewMemoryStore()
		node, err := Start(ctx, Config{Store: st, Elector: lease.Candidate(id), Identity: id,
			ReplicationAddr: "127.0.0.1:0", ServerTLS: srvTLS, ClientTLS: cliTLS,
			HTTPAddrFor: func(repl string) string { mu.Lock(); defer mu.Unlock(); return httpFor[repl] },
			Log:         slog.New(slog.NewTextHandler(io.Discard, nil))})
		if err != nil {
			t.Fatal(err)
		}
		lease.SetAddress(id, node.ReplicationAddr())
		h := apiserver.New(st, node, "", apiserver.WithReadiness(node.Ready), apiserver.WithIngestClientCert(srvTLS != nil))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		httpFor[node.ReplicationAddr()] = ln.Addr().String()
		mu.Unlock()
		// Each server gets its own config: http2 setup mutates
		// Server.TLSConfig in place (a data race the CI race detector
		// caught when servers shared one).
		var hsTLS *tls.Config
		if srvTLS != nil {
			hsTLS = srvTLS.Clone()
		}
		hs := &http.Server{Handler: h, TLSConfig: hsTLS}
		if srvTLS != nil {
			go func() { _ = hs.ServeTLS(ln, "", "") }()
		} else {
			go func() { _ = hs.Serve(ln) }()
		}
		scheme := "http"
		if srvTLS != nil {
			scheme = "https"
		}
		r := &replica{node: node, st: st, http: hs, url: scheme + "://" + ln.Addr().String()}
		out[id] = r
		t.Cleanup(func() { _ = hs.Close(); _ = node.Close() })
	}
	return lease, out
}

func entries(uuid string, from, n int) []store.Entry {
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	out := make([]store.Entry, n)
	for i := range out {
		out[i] = store.Entry{UUID: uuid, MetricName: "m", Timestamp: base.Add(time.Duration(from+i) * time.Second), Value: float64(from + i)}
	}
	return out
}

func count(t *testing.T, st *store.MemoryStore, uuid string) int {
	got, err := st.Query(context.Background(), uuid, store.QueryFilter{})
	if err != nil {
		return 0
	}
	return len(got)
}

// TestWritesReplicateForwardAndSurviveFailover, over mutual TLS: writes sent
// to either replica (the standby forwards) are on *both* stores when the
// write returns; after the leader dies the standby takes over with every
// acknowledged write and keeps accepting new ones.
func TestWritesReplicateForwardAndSurviveFailover(t *testing.T) {
	files, err := tlsutil.WriteTestPKI(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cli, _ := tlsutil.Client(files)
	lease, rs := startReplicas(t, []string{"a", "b"}, files)
	a, b := rs["a"], rs["b"]
	lease.Promote("a")
	eventually(t, a.node.Leading, "a never led")
	eventually(t, func() bool { return b.node.Ready() && a.node.InSyncStandbys() == 1 }, "standby never synced")

	ctx := context.Background()
	viaLeader := store.NewHTTPWriterTLS(a.url, 5*time.Second, cli)
	viaStandby := store.NewHTTPWriterTLS(b.url, 5*time.Second, cli)
	if err := viaLeader.PutBatch(ctx, entries("gpu", 0, 10)); err != nil {
		t.Fatal(err)
	}
	if err := viaStandby.PutBatch(ctx, entries("gpu", 10, 10)); err != nil {
		t.Fatalf("write through the standby (forwarded): %v", err)
	}
	if count(t, a.st, "gpu") != 20 || count(t, b.st, "gpu") != 20 {
		t.Fatalf("after acknowledged writes: leader=%d standby=%d, want 20/20", count(t, a.st, "gpu"), count(t, b.st, "gpu"))
	}

	// Leader dies; b takes over with everything.
	_ = a.http.Close()
	_ = a.node.Close()
	lease.Promote("b")
	eventually(t, b.node.Leading, "b never took over")
	if err := viaStandby.PutBatch(ctx, entries("gpu", 20, 5)); err != nil {
		t.Fatalf("write to new leader: %v", err)
	}
	if got := count(t, b.st, "gpu"); got != 25 {
		t.Fatalf("new leader holds %d entries, want 25", got)
	}
}

// TestIngestRequiresClientCertWithTLS: with internal TLS on, the ingest
// endpoint refuses callers without a verified client certificate (it was
// unauthenticated before), while public reads and probes don't need one.
func TestIngestRequiresClientCertWithTLS(t *testing.T) {
	files, _ := tlsutil.WriteTestPKI(t.TempDir())
	lease, rs := startReplicas(t, []string{"solo"}, files)
	lease.Promote("solo")
	r := rs["solo"]
	eventually(t, r.node.Leading, "never led")
	cli, _ := tlsutil.Client(files)
	noCert := cli.Clone()
	noCert.Certificates = nil
	anon := store.NewHTTPWriterTLS(r.url, 5*time.Second, noCert)
	if err := anon.PutBatch(context.Background(), entries("x", 0, 1)); err == nil {
		t.Fatal("ingest accepted without a client certificate")
	}
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: noCert}}
	for _, path := range []string{"/healthz", "/api/v1/gpus"} {
		resp, err := hc.Get(r.url + path)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("%s without client cert: %v %v", path, resp, err)
		}
		resp.Body.Close()
	}
}

func TestStandbyNotReadyUntilSynced(t *testing.T) {
	lease, rs := startReplicas(t, []string{"a", "b"}, tlsutil.Files{})
	if rs["b"].node.Ready() {
		t.Fatal("standby ready before any leader exists")
	}
	if err := rs["b"].node.PutBatch(context.Background(), entries("x", 0, 1)); err == nil {
		t.Fatal("write accepted with no leader")
	}
	lease.Promote("a")
	eventually(t, rs["b"].node.Ready, "standby never became ready")
}
