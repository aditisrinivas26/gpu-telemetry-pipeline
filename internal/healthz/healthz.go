// Package healthz is a tiny, opt-in liveness/readiness HTTP endpoint shared
// by cmd/streamer and cmd/collector. Neither otherwise listens on any
// port - they're pure producer/consumer workers - so without this,
// Kubernetes has no way to tell "running but wedged" apart from "running
// fine", and an exec-based probe isn't an option either (the runtime image
// is distroless and has no shell). cmd/api doesn't need this package: it's
// already a full HTTP server and serves its own /healthz as a normal route.
package healthz

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
)

// Server is a background /healthz listener. The zero value is not usable;
// construct one with Start. A nil *Server is valid for SetReady/Close
// (both are no-ops), so callers can do:
//
//	hz, err := healthz.Start(*healthAddr) // addr == "" -> hz == nil, err == nil
//	if err != nil { ... }
//	defer hz.Close()
//	...
//	hz.SetReady(true)
//
// unconditionally, whether or not health checks are enabled.
type Server struct {
	ready    atomic.Bool
	listener net.Listener
	httpSrv  *http.Server
	done     chan struct{}
}

// Start begins serving `GET /healthz` on addr in the background: 200 "ok"
// once SetReady(true) has been called, 503 "not ready" until then. Start
// returns (nil, nil) if addr is empty - the default, so health checks are
// opt-in and local/dev runs of multiple instances on one host don't fight
// over a port.
func Start(addr string) (*Server, error) {
	if addr == "" {
		return nil, nil
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	s := &Server{listener: ln, done: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handle)
	s.httpSrv = &http.Server{Handler: mux}

	go func() {
		defer close(s.done)
		_ = s.httpSrv.Serve(ln) // exits with http.ErrServerClosed from Close
	}()
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.listener.Addr().String() }

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	if s.ready.Load() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte("not ready"))
}

// SetReady flips the readiness state the handler reports, effective
// immediately. Safe to call on a nil *Server.
func (s *Server) SetReady(ready bool) {
	if s == nil {
		return
	}
	s.ready.Store(ready)
}

// Close shuts the health server down and waits for its serving goroutine
// to return before returning itself, leaving nothing behind. Safe to call
// on a nil *Server.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	err := s.httpSrv.Shutdown(context.Background())
	<-s.done
	return err
}
