package ha

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeAPIServer implements just enough of the coordination.k8s.io/v1 Lease
// REST API - GET, POST (create), PUT (update with resourceVersion
// optimistic concurrency) - for election tests.
type fakeAPIServer struct {
	mu    sync.Mutex
	lease *lease
	rv    int
	down  atomic.Bool
}

func (f *fakeAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.down.Load() {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	if r.Header.Get("Authorization") != "Bearer test-token" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		if f.lease == nil {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(f.lease)
	case http.MethodPost:
		if f.lease != nil {
			http.Error(w, "exists", http.StatusConflict)
			return
		}
		var l lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		f.rv++
		l.Metadata.ResourceVersion = strconv.Itoa(f.rv)
		f.lease = &l
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(f.lease)
	case http.MethodPut:
		var l lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		if f.lease == nil || l.Metadata.ResourceVersion != f.lease.Metadata.ResourceVersion {
			http.Error(w, "conflict", http.StatusConflict)
			return
		}
		f.rv++
		l.Metadata.ResourceVersion = strconv.Itoa(f.rv)
		f.lease = &l
		_ = json.NewEncoder(w).Encode(f.lease)
	}
}

func newCandidate(t *testing.T, srv *httptest.Server, id string) *LeaseElector {
	t.Helper()
	e, err := NewLeaseElector(Config{
		Namespace: "ns", Name: "broker", Identity: id, Address: id + ":9090",
		LeaseDuration: 600 * time.Millisecond, RenewDeadline: 400 * time.Millisecond, RetryPeriod: 100 * time.Millisecond,
		Host: srv.URL, Token: "test-token", HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

type tracker struct {
	mu      sync.Mutex
	leading map[string]bool
	max     int
	epochs  []int64
}

func (tr *tracker) lead(id string) func(int64) {
	return func(epoch int64) {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		tr.leading[id] = true
		n := 0
		for _, v := range tr.leading {
			if v {
				n++
			}
		}
		if n > tr.max {
			tr.max = n
		}
		tr.epochs = append(tr.epochs, epoch)
	}
}

func (tr *tracker) lose(id string) func() {
	return func() { tr.mu.Lock(); tr.leading[id] = false; tr.mu.Unlock() }
}

func waitUntil(t *testing.T, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSingleLeaderAndFailover: of three candidates exactly one leads; when
// it stops renewing (process gone), another takes over after the lease
// expires, with a strictly higher epoch; never two leaders at once.
func TestSingleLeaderAndFailover(t *testing.T) {
	api := &fakeAPIServer{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	tr := &tracker{leading: map[string]bool{}}
	ctxs := map[string]context.CancelFunc{}
	es := map[string]*LeaseElector{}
	for _, id := range []string{"a", "b", "c"} {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs[id] = cancel
		es[id] = newCandidate(t, srv, id)
		go es[id].Run(ctx, tr.lead(id), tr.lose(id))
	}
	defer func() {
		for _, c := range ctxs {
			c()
		}
	}()

	var first string
	waitUntil(t, 3*time.Second, func() bool {
		for id, e := range es {
			if e.IsLeader() {
				first = id
				return true
			}
		}
		return false
	}, "no leader elected")
	time.Sleep(500 * time.Millisecond)
	n := 0
	for _, e := range es {
		if e.IsLeader() {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d leaders", n)
	}
	for id, e := range es {
		if id != first {
			if h, addr := e.Leader(); h != first || addr != first+":9090" {
				t.Fatalf("follower %s sees leader %q at %q", id, h, addr)
			}
		}
	}
	firstEpoch := es[first].Epoch()

	ctxs[first]() // leader process dies (no lease release)
	var second string
	waitUntil(t, 5*time.Second, func() bool {
		for id, e := range es {
			if id != first && e.IsLeader() {
				second = id
				return true
			}
		}
		return false
	}, "no failover")
	if es[second].Epoch() <= firstEpoch {
		t.Fatalf("epoch did not increase: %d -> %d", firstEpoch, es[second].Epoch())
	}
	time.Sleep(300 * time.Millisecond)
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.max != 1 {
		t.Fatalf("observed %d simultaneous leaders", tr.max)
	}
}

// TestLeaderStepsDownWhenAPIServerUnreachable: a leader that can't renew
// for RenewDeadline must stop leading (before anyone else could take
// over), so a partitioned leader can't keep accepting writes.
func TestLeaderStepsDownWhenAPIServerUnreachable(t *testing.T) {
	api := &fakeAPIServer{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	e := newCandidate(t, srv, "solo")
	lost := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go e.Run(ctx, nil, func() { close(lost) })
	waitUntil(t, 2*time.Second, e.IsLeader, "never led")
	api.down.Store(true)
	select {
	case <-lost:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not step down while unable to renew")
	}
	if e.IsLeader() {
		t.Fatal("still reports leader")
	}
}

func TestConfigValidation(t *testing.T) {
	for _, c := range []Config{
		{Namespace: "n", Identity: "i", Host: "h"},
		{Namespace: "n", Name: "x", Host: "h"},
		{Namespace: "n", Name: "x", Identity: "i", Host: "h", LeaseDuration: time.Second, RenewDeadline: 2 * time.Second},
	} {
		if _, err := NewLeaseElector(c); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
	var s Static
	if !s.IsLeader() || s.Epoch() != 1 || !strings.Contains("self", func() string { h, _ := s.Leader(); return h }()) {
		t.Fatal("static elector")
	}
}

// TestReleaseHandsOverImmediately: a gracefully stopping leader releases
// the lease, and a standby takes over within a retry period or two rather
// than waiting out the lease duration.
func TestReleaseHandsOverImmediately(t *testing.T) {
	api := &fakeAPIServer{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	a, b := newCandidate(t, srv, "a"), newCandidate(t, srv, "b")
	a.cfg.LeaseDuration, a.cfg.RenewDeadline = 30*time.Second, 20*time.Second
	b.cfg.LeaseDuration, b.cfg.RenewDeadline = 30*time.Second, 20*time.Second
	actx, acancel := context.WithCancel(context.Background())
	go a.Run(actx, nil, nil)
	waitUntil(t, 2*time.Second, a.IsLeader, "a never led")
	bctx, bcancel := context.WithCancel(context.Background())
	defer bcancel()
	go b.Run(bctx, nil, nil)
	time.Sleep(300 * time.Millisecond)
	acancel()
	if err := a.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitUntil(t, 3*time.Second, b.IsLeader, "b did not take over after release")
	if time.Since(start) > 2*time.Second {
		t.Fatalf("handover took %v despite release (lease is 30s)", time.Since(start))
	}
}

// TestRestartedCandidateCannotStealFromSyncedStandby reproduces what was
// observed on minikube: the leader's process restarts under the same pod
// name. With per-process identities and eligibility, the restarted (empty)
// process must not reclaim leadership; the standby holding a complete copy
// takes over instead.
func TestRestartedCandidateCannotStealFromSyncedStandby(t *testing.T) {
	api := &fakeAPIServer{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	var synced sync.Map // identity -> epoch it holds a copy of
	mk := func(id string) *LeaseElector {
		e := newCandidate(t, srv, id)
		e.cfg.Eligible = func(epoch int64) bool { v, ok := synced.Load(id); return ok && v.(int64) >= epoch }
		return e
	}
	first := mk(ProcessIdentity("api-0"))
	ctx1, stop1 := context.WithCancel(context.Background())
	go first.Run(ctx1, nil, nil)
	waitUntil(t, 2*time.Second, first.IsLeader, "first never led")
	epoch := first.Epoch()

	standby := mk(ProcessIdentity("api-1"))
	synced.Store(standby.cfg.Identity, epoch) // it replicated the leader's state
	sctx, sstop := context.WithCancel(context.Background())
	defer sstop()
	go standby.Run(sctx, nil, nil)

	stop1()                                   // the leader's process dies...
	restarted := mk(ProcessIdentity("api-0")) // ...and restarts under the same pod name, empty
	if PodOf(restarted.cfg.Identity) != "api-0" || restarted.cfg.Identity == first.cfg.Identity {
		t.Fatal("process identity should keep the pod name but differ per process")
	}
	rctx, rstop := context.WithCancel(context.Background())
	defer rstop()
	go restarted.Run(rctx, nil, nil)

	waitUntil(t, 5*time.Second, standby.IsLeader, "synced standby never took over")
	time.Sleep(500 * time.Millisecond)
	if restarted.IsLeader() {
		t.Fatal("restarted empty process stole leadership from the synced standby")
	}
}

// TestColdStartWithNoEligibleCandidate: if nobody holds an up-to-date copy
// (everything restarted), someone still takes over after the cold-start
// grace instead of the system staying leaderless forever.
func TestColdStartWithNoEligibleCandidate(t *testing.T) {
	api := &fakeAPIServer{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	old := newCandidate(t, srv, "old")
	octx, ostop := context.WithCancel(context.Background())
	go old.Run(octx, nil, nil)
	waitUntil(t, 2*time.Second, old.IsLeader, "old never led")
	ostop()

	fresh := newCandidate(t, srv, ProcessIdentity("fresh"))
	fresh.cfg.Eligible = func(int64) bool { return false }
	fresh.cfg.ColdStartAfter = 600 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	go fresh.Run(ctx, nil, nil)
	waitUntil(t, 5*time.Second, fresh.IsLeader, "nobody ever took over a cold-started lease")
	if d := time.Since(start); d < fresh.cfg.LeaseDuration+fresh.cfg.ColdStartAfter-200*time.Millisecond {
		t.Fatalf("ineligible candidate took over after %v, before the cold-start grace", d)
	}
}
