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
	"sync"
	"sync/atomic"
	"time"
)

// DefaultLivenessWindow is how long /livez tolerates no Beat() calls
// before reporting unhealthy. It's deliberately generous relative to
// dialBrokerWithRetry's backoff cap (5s): a component waiting out a real
// outage keeps beating on every retry attempt (see cmd/streamer's and
// cmd/collector's call sites), so this window only ever trips when the
// process has stopped making progress entirely - a genuine deadlock or
// hang - which is the one failure mode a readinessProbe, by design,
// cannot distinguish from "working correctly but currently unavailable".
const DefaultLivenessWindow = 30 * time.Second

// closeTimeout bounds how long Close waits for in-flight probe requests.
const closeTimeout = 2 * time.Second

// Server is a background /healthz + /livez listener. The zero value is not
// usable; construct one with Start. A nil *Server is valid for
// SetReady/Beat/Close (all are no-ops), so callers can do:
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
	lastBeat atomic.Int64 // UnixNano of the most recent Beat() (or start)
	listener net.Listener
	mux      *http.ServeMux
	httpSrv  *http.Server
	done     chan struct{}

	stopSelfBeat chan struct{}
	wg           sync.WaitGroup
}

// Start begins serving in the background:
//
//   - `GET /healthz` - readiness: 200 "ok" once SetReady(true) has been
//     called, 503 "not ready" until then (or after SetReady(false)).
//   - `GET /livez` - liveness: 200 "alive" as long as Beat() has been
//     called within DefaultLivenessWindow, 503 "stalled" otherwise. Unlike
//     readiness, this is never tied to SetReady, so a component correctly
//     waiting out a dependency outage (readiness false, by design) is not
//     confused with one that has actually deadlocked.
//
// Start returns (nil, nil) if addr is empty - the default, so health
// checks are opt-in and local/dev runs of multiple instances on one host
// don't fight over a port.
func Start(addr string) (*Server, error) {
	if addr == "" {
		return nil, nil
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	s := &Server{listener: ln, mux: http.NewServeMux(), done: make(chan struct{})}
	s.lastBeat.Store(time.Now().UnixNano()) // alive from the moment it starts
	s.mux.HandleFunc("GET /healthz", s.handleReady)
	s.mux.HandleFunc("GET /livez", s.handleLive)
	s.httpSrv = &http.Server{Handler: s.mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		defer close(s.done)
		_ = s.httpSrv.Serve(ln) // exits with http.ErrServerClosed from Close
	}()
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Handle registers an additional route on this server's existing
// listener/mux (e.g. a /stats endpoint), so callers that want more than
// /healthz and /livez don't need a second port and flag. http.ServeMux is
// documented safe for concurrent Handle/ServeHTTP, so this may be called
// any time after Start returns, including while already serving traffic.
// Safe to call on a nil *Server (no-op).
func (s *Server) Handle(pattern string, handler http.HandlerFunc) {
	if s == nil {
		return
	}
	s.mux.HandleFunc(pattern, handler)
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.ready.Load() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte("not ready"))
}

func (s *Server) handleLive(w http.ResponseWriter, r *http.Request) {
	last := time.Unix(0, s.lastBeat.Load())
	if time.Since(last) < DefaultLivenessWindow {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("alive"))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte("stalled"))
}

// SetReady flips the readiness state /healthz reports, effective
// immediately. Safe to call on a nil *Server.
func (s *Server) SetReady(ready bool) {
	if s == nil {
		return
	}
	s.ready.Store(ready)
}

// Beat records that the caller is still making forward progress, resetting
// /livez's window. Call this from every iteration of a long-running loop -
// including a failed/retrying one (e.g. each dialBrokerWithRetry attempt,
// each consumePartition fetch), since retrying is still progress, unlike
// truly wedging - not only on success. Safe to call on a nil *Server.
func (s *Server) Beat() {
	if s == nil {
		return
	}
	s.lastBeat.Store(time.Now().UnixNano())
}

// StartSelfBeat spawns a background goroutine that calls Beat() every
// interval. Call it unconditionally alongside any explicit, per-iteration
// Beat() calls a component also makes - the two are complementary, not
// alternatives. The explicit calls catch a component's own business logic
// wedging (an infinite loop, a deadlocked mutex) while the rest of the
// process keeps scheduling; the ticker is the floor underneath that,
// needed because not every component has a per-iteration call site that's
// guaranteed to fire inside DefaultLivenessWindow - cmd/collector's
// consumer.Next, for one, long-polls the broker in an internal loop that
// can legitimately run for a long time with no return to its caller
// whenever a partition is genuinely idle, which would otherwise read as
// "stalled" rather than "fine, just quiet". What StartSelfBeat alone
// cannot do is detect one specific goroutine wedging while everything
// else, including this ticker, keeps running - only a true full-process
// hang (every goroutine blocked) stops the ticker too. Safe to call on a
// nil *Server (no-op). The goroutine is joined by Close, same as the HTTP
// server's.
func (s *Server) StartSelfBeat(interval time.Duration) {
	if s == nil {
		return
	}
	s.stopSelfBeat = make(chan struct{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopSelfBeat:
				return
			case <-ticker.C:
				s.Beat()
			}
		}
	}()
}

// Close shuts the health server down and waits for its serving goroutine
// (and, if started, StartSelfBeat's) to return before returning itself,
// leaving nothing behind. Safe to call on a nil *Server.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	if s.stopSelfBeat != nil {
		close(s.stopSelfBeat)
	}
	// Bounded: a probe (or /stats scraper) connection stuck mid-request
	// must not be able to hang process exit past the pod's grace period.
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	err := s.httpSrv.Shutdown(ctx)
	if err != nil {
		_ = s.httpSrv.Close()
	}
	<-s.done
	s.wg.Wait()
	return err
}
