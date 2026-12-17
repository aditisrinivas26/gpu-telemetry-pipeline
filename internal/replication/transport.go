package replication

import (
	"context"
	"crypto/tls"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// RPCClient adapts *rpc.Client to Caller with context support.
type RPCClient struct{ C *rpc.Client }

// CallRaw implements Caller.
func (r RPCClient) CallRaw(ctx context.Context, method string, args, reply any) error {
	call := r.C.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-call.Done:
		return res.Error
	}
}

// Dial connects to a replication endpoint (TLS when cfg is non-nil).
func Dial(addr string, cfg *tls.Config) (Caller, func(), error) {
	d := &net.Dialer{Timeout: 5 * time.Second}
	var conn net.Conn
	var err error
	if cfg != nil {
		conn, err = tls.DialWithDialer(d, "tcp", addr, cfg)
	} else {
		conn, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return nil, nil, err
	}
	c := rpc.NewClient(conn)
	return RPCClient{C: c}, func() { _ = c.Close() }, nil
}

// Server serves a Service on its own listener (the api's replication port;
// the broker instead registers the Service on its existing RPC listener).
type Server struct {
	ln     net.Listener
	wg     sync.WaitGroup
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

// Serve listens on addr (TLS when cfg is non-nil) and serves svc.
func Serve(addr string, cfg *tls.Config, svc *Service) (*Server, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Replication", svc); err != nil {
		return nil, err
	}
	var ln net.Listener
	var err error
	if cfg != nil {
		ln, err = tls.Listen("tcp", addr, cfg)
	} else {
		ln, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	s := &Server{ln: ln, conns: map[net.Conn]struct{}{}}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				_ = c.Close()
				return
			}
			s.conns[c] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				srv.ServeConn(c)
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
		}
	}()
	return s, nil
}

// Addr returns the listen address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the server and waits for connection handlers.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	err := s.ln.Close()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return err
}
