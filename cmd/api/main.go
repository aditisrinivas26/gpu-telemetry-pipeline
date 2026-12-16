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
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/store"
)

// buildServer assembles the production *http.Server exactly as main() runs
// it: a fresh store, the full API gateway handler, and the timeouts a
// public-facing listener needs (no indefinitely-held connections). Split
// out from main so it can be exercised directly in tests without binding a
// real port.
func buildServer(listenAddr string, maxSamplesPerGPU int) *http.Server {
	st := store.NewMemoryStore(store.WithMaxSamplesPerGPU(maxSamplesPerGPU))
	handler := apiserver.New(st, st)

	return &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func main() {
	listenAddr := flag.String("addr", ":8080", "address the API server listens on")
	maxSamplesPerGPU := flag.Int("max-samples-per-gpu", store.DefaultMaxSamplesPerGPU, "cap on retained samples per GPU; oldest are evicted beyond this (<=0 means unbounded)")
	flag.Parse()

	srv := buildServer(*listenAddr, *maxSamplesPerGPU)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Printf("api: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("api: shutdown: %v", err)
		}
	}()

	log.Printf("api: listening on %s", *listenAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("api: serve: %v", err)
	}
}
