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
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/store"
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
func buildServer(listenAddr string, maxSamplesPerGPU int, walPath, apiKey string, walCompactInterval time.Duration) (*http.Server, io.Closer, error) {
	var st interface {
		store.Reader
		store.Writer
	}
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

	handler := apiserver.New(st, st, apiKey)
	return &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}, closer, nil
}

func main() {
	listenAddr := flag.String("addr", ":8080", "address the API server listens on")
	maxSamplesPerGPU := flag.Int("max-samples-per-gpu", store.DefaultMaxSamplesPerGPU, "cap on retained samples per GPU; oldest are evicted beyond this (<=0 means unbounded)")
	walPath := flag.String("wal-path", "", "if set, durably persist every ingested entry to this file and replay it on startup, so telemetry survives a restart (requires a writable, persistent path, e.g. a mounted PVC - see deployments/helm)")
	walCompactInterval := flag.Duration("wal-compact-interval", 0, "if --wal-path is set and this is > 0, additionally rewrite the WAL down to its currently-retained entries on this interval (on top of the one-time compaction already done after replay), bounding its growth for a process that runs a long time between restarts; <= 0 (the default) means only that one-time compaction happens")
	apiKey := flag.String("api-key", "", "if set, require a matching X-API-Key header on the public query endpoints (not the internal ingest endpoint - see deployments/helm's api.auth)")
	flag.Parse()

	// A JSON handler, not the default text one: structured fields are
	// what make logs queryable at real scale (by the exact field that
	// matters) rather than grepped by substring, which is all a plain
	// log.Printf message supports.
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	srv, closer, err := buildServer(*listenAddr, *maxSamplesPerGPU, *walPath, *apiKey, *walCompactInterval)
	if err != nil {
		slog.Error("build server failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		slog.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Warn("shutdown failed", "err", err)
		}
		if err := closer.Close(); err != nil {
			slog.Warn("store close failed", "err", err)
		}
	}()

	slog.Info("listening", "addr", *listenAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("serve failed", "err", err)
		os.Exit(1)
	}
}
