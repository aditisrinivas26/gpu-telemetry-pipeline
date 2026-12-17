// Command api is the REST API Gateway: it owns the canonical in-memory
// telemetry store, serves the public GPU/telemetry query endpoints, and
// accepts entries pushed by cmd/collector instances over an internal
// ingest endpoint.
//
// The public endpoints are documented with swaggo/swag annotations (see
// internal/apiserver/handlers.go); `make openapi` runs `swag init` against
// them to (re)generate api/swagger.json and api/swagger.yaml.
//
//	@title			Elastic GPU Telemetry Pipeline API
//	@version		1.0.0
//	@description	Query GPU inventory and telemetry collected by the pipeline's streamers/collectors.
//	@BasePath		/
//	@schemes		http
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"gputelemetry/internal/apiha"
	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/ha"
	"gputelemetry/internal/logging"
	"gputelemetry/internal/metrics"
	"gputelemetry/internal/oidc"
	"gputelemetry/internal/store"
	"gputelemetry/internal/tlsutil"
	"gputelemetry/internal/version"
)

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// closerFunc adapts a plain func to io.Closer, for composing an extra
// cleanup step (stopping the periodic-compaction goroutine below) onto
// whatever Close behavior buildServer already decided on.
type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// buildServer assembles the production *http.Server exactly as main() runs
// it: a store, the full API gateway handler, and the timeouts a
// public-facing listener needs (no indefinitely-held connections). Split
// out from main so it can be exercised directly in tests without binding a
// real port.
//
// walPath empty (the default) means an in-memory-only store, exactly as
// before this - the behavior every existing test and the documented
// "Sample user workflow" already depend on is unchanged. Setting it swaps
// in a store.PersistentStore instead, so telemetry survives this process
// restarting (addressing the single-in-memory-instance "known
// limitation") - replaying walPath's existing contents (if any) first,
// then compacting once immediately (see store.NewPersistentStore).
// walCompactInterval > 0 additionally compacts periodically - on top of
// that one-time post-replay compaction - for a process that runs a long
// time between restarts; <= 0 (the default) means only the post-replay
// compaction happens. The returned io.Closer must be Closed on shutdown
// so the WAL file handle is flushed and released (and, if
// walCompactInterval > 0, the compaction goroutine is stopped and joined
// first); it's a no-op when walPath is empty.
//
// opts are passed through to apiserver.New (readiness hook, bearer auth).
func buildServer(listenAddr string, maxSamplesPerGPU int, walPath, apiKey string, walCompactInterval time.Duration, opts ...apiserver.Option) (*http.Server, io.Closer, error) {
	st, closer, err := buildStore(maxSamplesPerGPU, walPath, walCompactInterval)
	if err != nil {
		return nil, nil, err
	}
	return newHTTPServer(listenAddr, apiserver.New(st, st, apiKey, opts...)), closer, nil
}

// apiStore is what cmd/api needs from its store: reads, batched writes,
// paging (for replication snapshots) and counts (for metrics).
type apiStore interface {
	store.Reader
	store.BatchWriter
	Page(cursor string, max int) ([]store.Entry, string, bool)
	Counts() (gpus, entries int)
}

// buildStore opens the in-memory or WAL-backed store (see buildServer).
func buildStore(maxSamplesPerGPU int, walPath string, walCompactInterval time.Duration) (apiStore, io.Closer, error) {
	var st apiStore
	var closer io.Closer = nopCloser{}

	if walPath == "" {
		st = store.NewMemoryStore(store.WithMaxSamplesPerGPU(maxSamplesPerGPU))
	} else {
		ps, replayed, err := store.NewPersistentStore(walPath, store.WithMaxSamplesPerGPU(maxSamplesPerGPU))
		if err != nil {
			return nil, nil, fmt.Errorf("api: open wal store at %s: %w", walPath, err)
		}
		slog.Info("replayed wal", "wal_path", walPath, "entries", replayed)
		st, closer = ps, ps

		if walCompactInterval > 0 {
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				ticker := time.NewTicker(walCompactInterval)
				defer ticker.Stop()
				for {
					select {
					case <-stop:
						return
					case <-ticker.C:
						if err := ps.Compact(); err != nil {
							slog.Warn("periodic wal compaction failed", "wal_path", walPath, "err", err)
						} else {
							slog.Info("periodic wal compaction done", "wal_path", walPath)
						}
					}
				}
			}()
			inner := closer
			closer = closerFunc(func() error {
				close(stop)
				<-done
				return inner.Close()
			})
		}
	}

	return st, closer, nil
}

func newHTTPServer(listenAddr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// serve runs srv on ln until ctx is done, then shuts down gracefully, in
// the order Kubernetes needs:
//
//  1. setDraining(): /healthz starts failing, so the endpoints controller
//     removes this pod from the Service - while it keeps serving.
//  2. Wait drainDelay: endpoint removal propagates to kube-proxy/ingress/
//     Envoy asynchronously; without this pause, requests already routed
//     here would hit a closed listener (connection refused) during that
//     window. Must be shorter than terminationGracePeriodSeconds.
//  3. srv.Shutdown: stop accepting, wait (up to shutdownTimeout) for
//     in-flight requests - including collector ingest POSTs - to finish.
//  4. closer.Close(): only now, with no request able to Put, stop the
//     compaction goroutine and fsync+close the WAL.
//
// It returns only after all four steps. The previous main() returned as
// soon as ListenAndServe returned http.ErrServerClosed - which happens the
// moment Shutdown *starts* - so the process could exit while in-flight
// requests were still draining and before the WAL was ever closed.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, closer io.Closer, setDraining func(), drainDelay, shutdownTimeout time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		// Serve failed on its own (not via Shutdown): still release the store.
		return errors.Join(err, closer.Close())
	case <-ctx.Done():
	}

	slog.Info("shutting down", "drain_delay", drainDelay, "shutdown_timeout", shutdownTimeout)
	if setDraining != nil {
		setDraining()
	}
	if drainDelay > 0 {
		time.Sleep(drainDelay)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		// Slow clients outlived the timeout: not a failure of this
		// process, so it's logged rather than turned into a non-zero exit.
		slog.Warn("graceful shutdown timed out; closing remaining connections", "err", err)
		_ = srv.Close()
	}
	var serveErr error
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		serveErr = err
	}
	if err := closer.Close(); err != nil {
		return errors.Join(serveErr, fmt.Errorf("store close: %w", err))
	}
	slog.Info("shutdown complete")
	return serveErr
}

func splitList(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func main() {
	listenAddr := flag.String("addr", ":8080", "address the API server listens on")
	maxSamplesPerGPU := flag.Int("max-samples-per-gpu", store.DefaultMaxSamplesPerGPU, "cap on retained samples per GPU; oldest are evicted beyond this (<=0 means unbounded)")
	walPath := flag.String("wal-path", "", "if set, durably persist every ingested entry to this file and replay it on startup, so telemetry survives a restart (requires a writable, persistent path, e.g. a mounted PVC - see deployments/helm)")
	walCompactInterval := flag.Duration("wal-compact-interval", 0, "if --wal-path is set and this is > 0, additionally rewrite the WAL down to its currently-retained entries on this interval (on top of the one-time compaction already done after replay); <= 0 (the default) means only that one-time compaction happens")
	apiKey := flag.String("api-key", "", "if set, require a matching X-API-Key header on the public query endpoints (not the internal ingest endpoint - see deployments/helm's api.auth)")
	logLevel := flag.String("log-level", "info", logging.FlagUsage)
	drainDelay := flag.Duration("drain-delay", 0, "on SIGTERM, fail /healthz and keep serving for this long before closing the listener, so Kubernetes can remove the pod from Service endpoints first (the chart sets 5s; 0 for local runs)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "max time to wait for in-flight requests after the drain delay before forcing connections closed")
	oidcIssuer := flag.String("oidc-issuer", "", "if set, accept OAuth2/OIDC JWT bearer tokens from this issuer (exact iss claim) on the public query endpoints; keys come from its discovery document unless --oidc-jwks-url is set")
	oidcAudience := flag.String("oidc-audience", "", "required aud claim for bearer tokens (required with --oidc-issuer)")
	oidcJWKSURL := flag.String("oidc-jwks-url", "", "explicit JWKS URL, skipping OIDC discovery")
	oidcScopes := flag.String("oidc-required-scopes", "", "comma-separated scopes every bearer token must carry (scope or scp claim), e.g. telemetry:read")
	haLease := flag.String("ha-lease", "", "enable leader/standby replicas using this Kubernetes Lease name (requires running in-cluster with RBAC for coordination.k8s.io leases; each replica needs its own --wal-path volume)")
	replAddr := flag.String("replication-addr", ":8090", "with --ha-lease: address the replication RPC listens on")
	advertiseAddr := flag.String("advertise-addr", "", "with --ha-lease: this replica's replication address as standbys reach it (default $POD_IP plus the --replication-addr port)")
	identity := flag.String("identity", "", "with --ha-lease: this replica's identity (default $POD_NAME, then hostname)")
	showVersion := flag.Bool("version", false, "print the version and exit")
	tlsFiles := tlsutil.RegisterFlags(flag.CommandLine)
	flag.Parse()
	if *showVersion {
		fmt.Println(version.Version)
		return
	}

	if _, err := logging.Setup(*logLevel); err != nil {
		slog.Error("invalid --log-level", "err", err)
		os.Exit(1)
	}
	serverTLS, err := tlsutil.Server(*tlsFiles, false)
	if err != nil {
		slog.Error("invalid TLS configuration", "err", err)
		os.Exit(1)
	}
	clientTLS, err := tlsutil.Client(*tlsFiles)
	if err != nil {
		slog.Error("invalid TLS configuration", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, closer, err := buildStore(*maxSamplesPerGPU, *walPath, *walCompactInterval)
	if err != nil {
		slog.Error("open store failed", "err", err)
		os.Exit(1)
	}

	reg := metrics.New()
	reg.NewGaugeFunc("gpu_telemetry_api_gpus", "GPUs with retained telemetry.", func() float64 { g, _ := st.Counts(); return float64(g) })
	reg.NewGaugeFunc("gpu_telemetry_api_retained_entries", "Telemetry entries currently retained.", func() float64 { _, e := st.Counts(); return float64(e) })

	var writer store.Writer = st
	var draining atomic.Bool
	ready := func() bool { return !draining.Load() }
	var node *apiha.Node
	if *haLease != "" {
		if *identity == "" {
			*identity = os.Getenv("POD_NAME")
		}
		if *identity == "" {
			*identity, _ = os.Hostname()
		}
		addr := *advertiseAddr
		if addr == "" {
			_, port, _ := net.SplitHostPort(*replAddr)
			addr = net.JoinHostPort(os.Getenv("POD_IP"), port)
		}
		_, apiPortStr, _ := net.SplitHostPort(*listenAddr)
		apiPort, _ := strconv.Atoi(apiPortStr)
		// Per-process identity plus eligibility: a restarted replica (whose
		// WAL may be behind) must not reclaim leadership from a standby that
		// holds every acknowledged write (see ha.Config.Eligible).
		*identity = ha.ProcessIdentity(*identity)
		var nodeRef atomic.Pointer[apiha.Node]
		elector, err := ha.NewLeaseElector(ha.Config{Name: *haLease, Namespace: os.Getenv("POD_NAMESPACE"), Identity: *identity, Address: addr,
			Eligible: func(epoch int64) bool { n := nodeRef.Load(); return n != nil && n.SyncedEpoch() >= epoch }})
		if err != nil {
			slog.Error("ha setup failed", "err", err)
			os.Exit(1)
		}
		node, err = apiha.Start(ctx, apiha.Config{Store: st, Elector: elector, Identity: *identity, ReplicationAddr: *replAddr,
			APIPort: apiPort, ServerTLS: serverTLS, ClientTLS: clientTLS})
		if err != nil {
			slog.Error("start replication failed", "err", err)
			os.Exit(1)
		}
		nodeRef.Store(node)
		writer = node
		ready = func() bool { return !draining.Load() && node.Ready() }
		reg.NewGaugeFunc("gpu_telemetry_api_leader", "1 if this replica is the write leader.", func() float64 { return b2f(node.Leading()) })
		reg.NewGaugeFunc("gpu_telemetry_api_in_sync_standbys", "Standby replicas replicating synchronously from this leader.", func() float64 { return float64(node.InSyncStandbys()) })
		inner := closer
		closer = closerFunc(func() error { _ = node.Close(); return inner.Close() })
	}

	opts := []apiserver.Option{apiserver.WithReadiness(ready), apiserver.WithMetrics(reg),
		apiserver.WithIngestClientCert(serverTLS != nil && serverTLS.ClientCAs != nil)}
	if *oidcIssuer != "" {
		v, err := oidc.New(oidc.Config{
			Issuer:         *oidcIssuer,
			Audience:       *oidcAudience,
			JWKSURL:        *oidcJWKSURL,
			RequiredScopes: splitList(*oidcScopes),
		})
		if err != nil {
			slog.Error("invalid OIDC configuration", "err", err)
			os.Exit(1)
		}
		opts = append(opts, apiserver.WithBearerAuth(v))
	}
	srv := newHTTPServer(*listenAddr, apiserver.New(st, writer, *apiKey, opts...))

	var ln net.Listener
	if serverTLS != nil {
		ln, err = tls.Listen("tcp", *listenAddr, serverTLS)
	} else {
		ln, err = net.Listen("tcp", *listenAddr)
	}
	if err != nil {
		_ = closer.Close()
		slog.Error("listen failed", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}

	if node != nil {
		go func() {
			select {
			case <-ctx.Done():
			case <-node.Lost:
				slog.Error("lost api write leadership; exiting to restart as a standby")
				_ = srv.Close()
				_ = closer.Close()
				os.Exit(1)
			}
		}()
	}
	go func() { <-ctx.Done(); stop() }() // a second signal now kills immediately

	slog.Info("listening", "addr", ln.Addr().String(), "wal_path", *walPath, "tls", serverTLS != nil, "ha", *haLease != "",
		"api_key_auth", *apiKey != "", "oidc_issuer", *oidcIssuer, "max_samples_per_gpu", *maxSamplesPerGPU, "version", version.Version)
	if err := serve(ctx, srv, ln, closer, func() { draining.Store(true) }, *drainDelay, *shutdownTimeout); err != nil {
		slog.Error("server exited with error", "err", err)
		os.Exit(1)
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
