// Package ha provides leader election for the broker and api high-
// availability modes, using a Kubernetes coordination.k8s.io/v1 Lease via
// the API server's REST interface and nothing but the standard library (no
// client-go: this module has no dependencies).
//
// The algorithm mirrors client-go's leaderelection package:
//
//   - Every RetryPeriod each candidate reads the Lease.
//   - If nobody holds it, or the holder's renewTime has not changed for
//     LeaseDuration as observed by *this* candidate's clock (so clock skew
//     between nodes doesn't matter), the candidate takes it with an
//     optimistic-concurrency update (resourceVersion); exactly one
//     concurrent taker wins, the others get 409 Conflict.
//   - The holder renews every RetryPeriod. If it cannot renew within
//     RenewDeadline (< LeaseDuration) it steps down - before any other
//     candidate can consider the lease expired, which is what prevents two
//     leaders at once (assuming bounded clock *rate* drift, as Kubernetes
//     itself does).
//
// Epoch is the Lease's leaseTransitions after acquiring: it strictly
// increases with every change of leader and is used to fence a deposed
// leader's replication traffic. The leader publishes its replication
// address in an annotation so standbys know where to pull from.
package ha

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// AddressAnnotation carries the leader's replication address on the Lease.
const AddressAnnotation = "gpu-telemetry.io/leader-address"

// Elector reports leadership; implementations: *LeaseElector (Kubernetes)
// and *Static (always leader, for non-HA mode).
type Elector interface {
	// Run campaigns until ctx is done, calling onLead when this candidate
	// becomes leader and onLose when it stops being one.
	Run(ctx context.Context, onLead func(epoch int64), onLose func())
	IsLeader() bool
	Epoch() int64
	// Leader returns the current leader's identity and address as last
	// observed ("" if unknown).
	Leader() (identity, address string)
	// Release gives up leadership (graceful shutdown).
	Release(ctx context.Context) error
}

// Static is an Elector that is always the leader at epoch 1.
type Static struct{ Address string }

func (s *Static) Run(ctx context.Context, onLead func(int64), onLose func()) {
	if onLead != nil {
		onLead(1)
	}
	<-ctx.Done()
}
func (s *Static) IsLeader() bool           { return true }
func (s *Static) Epoch() int64             { return 1 }
func (s *Static) Leader() (string, string) { return "self", s.Address }

// Config configures a LeaseElector.
type Config struct {
	Namespace, Name string // the Lease
	Identity        string // this candidate (pod name)
	Address         string // this candidate's replication address
	LeaseDuration   time.Duration
	RenewDeadline   time.Duration
	RetryPeriod     time.Duration

	// API server access; zero values mean in-cluster defaults.
	Host       string // e.g. https://10.96.0.1:443
	Token      string
	HTTPClient *http.Client
	Now        func() time.Time
}

// LeaseElector campaigns for a Kubernetes Lease.
type LeaseElector struct {
	cfg Config

	mu          sync.Mutex
	leader      bool
	epoch       int64
	holder      string
	holderAddr  string
	observed    string    // last observed holder+renewTime
	observedAt  time.Time // when observed last changed
	lastRenewed time.Time
}

// NewLeaseElector validates cfg and fills defaults (15s/10s/2s timing,
// in-cluster API server, service-account token and CA).
func NewLeaseElector(cfg Config) (*LeaseElector, error) {
	if cfg.Name == "" || cfg.Identity == "" {
		return nil, errors.New("ha: lease name and identity are required")
	}
	if cfg.Namespace == "" {
		if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			cfg.Namespace = strings.TrimSpace(string(b))
		}
	}
	if cfg.Namespace == "" {
		return nil, errors.New("ha: namespace is required (or run in-cluster)")
	}
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = 15 * time.Second
	}
	if cfg.RenewDeadline == 0 {
		cfg.RenewDeadline = 10 * time.Second
	}
	if cfg.RetryPeriod == 0 {
		cfg.RetryPeriod = 2 * time.Second
	}
	if cfg.RenewDeadline >= cfg.LeaseDuration {
		return nil, errors.New("ha: renew deadline must be shorter than the lease duration")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Host == "" {
		h, p := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if h == "" {
			return nil, errors.New("ha: not running in a cluster (KUBERNETES_SERVICE_HOST unset) and no host given")
		}
		cfg.Host = "https://" + net.JoinHostPort(h, p)
	}
	if cfg.HTTPClient == nil {
		pool := x509.NewCertPool()
		if ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"); err == nil {
			pool.AppendCertsFromPEM(ca)
		}
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
	}
	return &LeaseElector{cfg: cfg}, nil
}

func (e *LeaseElector) IsLeader() bool { e.mu.Lock(); defer e.mu.Unlock(); return e.leader }
func (e *LeaseElector) Epoch() int64   { e.mu.Lock(); defer e.mu.Unlock(); return e.epoch }
func (e *LeaseElector) Leader() (string, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.holder, e.holderAddr
}

// Run campaigns until ctx is done. When ctx ends while leading, onLose is
// called (the caller is shutting down anyway).
func (e *LeaseElector) Run(ctx context.Context, onLead func(int64), onLose func()) {
	t := time.NewTicker(e.cfg.RetryPeriod)
	defer t.Stop()
	for {
		e.tick(ctx, onLead, onLose)
		select {
		case <-ctx.Done():
			if e.IsLeader() {
				e.setLeader(false, 0)
				if onLose != nil {
					onLose()
				}
			}
			return
		case <-t.C:
		}
	}
}

func (e *LeaseElector) setLeader(v bool, epoch int64) {
	e.mu.Lock()
	e.leader = v
	if v {
		e.epoch = epoch
	}
	e.mu.Unlock()
}

func (e *LeaseElector) tick(ctx context.Context, onLead func(int64), onLose func()) {
	now := e.cfg.Now()
	wasLeader := e.IsLeader()
	epoch, ok, err := e.tryAcquireOrRenew(ctx, now)
	if err != nil {
		slog.Debug("lease attempt failed", "lease", e.cfg.Name, "err", err)
	}
	switch {
	case ok && !wasLeader:
		e.setLeader(true, epoch)
		slog.Info("acquired leadership", "lease", e.cfg.Name, "identity", e.cfg.Identity, "epoch", epoch)
		if onLead != nil {
			onLead(epoch)
		}
	case ok:
		e.mu.Lock()
		e.lastRenewed = now
		e.mu.Unlock()
	case wasLeader:
		e.mu.Lock()
		expired := now.Sub(e.lastRenewed) >= e.cfg.RenewDeadline
		// Someone else visibly holds the lease: step down at once rather
		// than wait out the renew deadline.
		usurped := err == nil && e.holder != "" && e.holder != e.cfg.Identity
		e.mu.Unlock()
		if expired || usurped {
			e.setLeader(false, 0)
			slog.Warn("lost leadership: could not renew the lease within the renew deadline", "lease", e.cfg.Name, "identity", e.cfg.Identity)
			if onLose != nil {
				onLose()
			}
		}
	}
	if ok {
		e.mu.Lock()
		e.lastRenewed = now
		e.mu.Unlock()
	}
}

// lease is the subset of a coordination.k8s.io/v1 Lease this package uses.
type lease struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name            string            `json:"name"`
		Namespace       string            `json:"namespace"`
		ResourceVersion string            `json:"resourceVersion,omitempty"`
		Annotations     map[string]string `json:"annotations,omitempty"`
	} `json:"metadata"`
	Spec struct {
		HolderIdentity       string `json:"holderIdentity,omitempty"`
		LeaseDurationSeconds int    `json:"leaseDurationSeconds,omitempty"`
		AcquireTime          string `json:"acquireTime,omitempty"`
		RenewTime            string `json:"renewTime,omitempty"`
		LeaseTransitions     int64  `json:"leaseTransitions"`
	} `json:"spec"`
}

// microTime is Kubernetes' MicroTime wire format.
const microTime = "2006-01-02T15:04:05.000000Z07:00"

var errConflict = errors.New("ha: lease update conflict")

func (e *LeaseElector) url(withName bool) string {
	u := fmt.Sprintf("%s/apis/coordination.k8s.io/v1/namespaces/%s/leases", strings.TrimRight(e.cfg.Host, "/"), e.cfg.Namespace)
	if withName {
		u += "/" + e.cfg.Name
	}
	return u
}

func (e *LeaseElector) do(ctx context.Context, method, url string, body any) (*lease, int, error) {
	var l lease
	status, err := e.doJSON(ctx, method, url, body, &l)
	if err != nil {
		return nil, status, err
	}
	return &l, status, nil
}

// doJSON performs an authenticated API-server request, decoding a
// successful response into out (if non-nil).
func (e *LeaseElector) doJSON(ctx context.Context, method, url string, body, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	tok := e.cfg.Token
	if tok == "" {
		// Re-read every call: projected service-account tokens rotate.
		if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
			tok = strings.TrimSpace(string(b))
		}
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := e.cfg.HTTPClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusConflict {
		return resp.StatusCode, errConflict
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("ha: %s %s: %s: %s", method, url, resp.Status, strings.TrimSpace(string(data)))
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// tryAcquireOrRenew performs one election round and reports whether this
// candidate holds the lease afterwards, with its epoch.
func (e *LeaseElector) tryAcquireOrRenew(ctx context.Context, now time.Time) (int64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, e.cfg.RetryPeriod)
	defer cancel()
	nowStr := now.UTC().Format(microTime)
	durSecs := int(e.cfg.LeaseDuration / time.Second)

	cur, status, err := e.do(ctx, http.MethodGet, e.url(true), nil)
	if status == http.StatusNotFound {
		var l lease
		l.APIVersion, l.Kind = "coordination.k8s.io/v1", "Lease"
		l.Metadata.Name, l.Metadata.Namespace = e.cfg.Name, e.cfg.Namespace
		l.Metadata.Annotations = map[string]string{AddressAnnotation: e.cfg.Address}
		l.Spec.HolderIdentity, l.Spec.LeaseDurationSeconds = e.cfg.Identity, durSecs
		l.Spec.AcquireTime, l.Spec.RenewTime, l.Spec.LeaseTransitions = nowStr, nowStr, 1
		if _, _, err := e.do(ctx, http.MethodPost, e.url(false), l); err != nil {
			return 0, false, err
		}
		e.observe(e.cfg.Identity, e.cfg.Address, nowStr, now)
		return 1, true, nil
	}
	if err != nil {
		return 0, false, err
	}

	holder := cur.Spec.HolderIdentity
	e.observe(holder, cur.Metadata.Annotations[AddressAnnotation], cur.Spec.RenewTime, now)

	if holder != e.cfg.Identity {
		e.mu.Lock()
		expired := holder == "" || now.Sub(e.observedAt) > e.cfg.LeaseDuration
		e.mu.Unlock()
		if !expired {
			return 0, false, nil
		}
		cur.Spec.LeaseTransitions++
		cur.Spec.AcquireTime = nowStr
	}
	cur.Spec.HolderIdentity = e.cfg.Identity
	cur.Spec.RenewTime = nowStr
	cur.Spec.LeaseDurationSeconds = durSecs
	if cur.Metadata.Annotations == nil {
		cur.Metadata.Annotations = map[string]string{}
	}
	cur.Metadata.Annotations[AddressAnnotation] = e.cfg.Address
	upd, _, err := e.do(ctx, http.MethodPut, e.url(true), cur)
	if err != nil {
		return 0, false, err
	}
	e.observe(e.cfg.Identity, e.cfg.Address, nowStr, now)
	return upd.Spec.LeaseTransitions, true, nil
}

// observe records the holder/renewTime seen, resetting the local expiry
// clock whenever it changes.
func (e *LeaseElector) observe(holder, addr, renew string, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := holder + "|" + renew
	if key != e.observed {
		e.observed, e.observedAt = key, now
	}
	e.holder, e.holderAddr = holder, addr
}

// Release gives up the lease if this candidate holds it (graceful
// shutdown), so a standby can take over immediately instead of waiting out
// LeaseDuration. Best effort: on failure the lease simply expires.
func (e *LeaseElector) Release(ctx context.Context) error {
	cur, _, err := e.do(ctx, http.MethodGet, e.url(true), nil)
	if err != nil {
		return err
	}
	if cur.Spec.HolderIdentity != e.cfg.Identity {
		return nil
	}
	cur.Spec.HolderIdentity = ""
	cur.Spec.RenewTime = e.cfg.Now().UTC().Format(microTime)
	if _, _, err := e.do(ctx, http.MethodPut, e.url(true), cur); err != nil {
		return err
	}
	e.setLeader(false, 0)
	return nil
}

// Release is a no-op for Static.
func (s *Static) Release(context.Context) error { return nil }
