package mq

import (
	"crypto/tls"
	"net"
	"net/rpc"
	"sync"
)

// Server exposes a Broker over TCP using net/rpc, so producers and
// consumers running in other processes (other pods, in the Kubernetes
// deployment) can reach it. It is the "service" half of "implement either
// as a library or as a service" - the Broker itself remains a plain
// in-memory library; Server is an optional transport wrapped around it.
type Server struct {
	listener net.Listener
	rpc      *rpc.Server
	service  *BrokerService

	wg sync.WaitGroup

	connMu sync.Mutex
	conns  map[net.Conn]struct{}

	closeOnce sync.Once
	closed    chan struct{}
}

// ServerOptions configures ListenWith.
type ServerOptions struct {
	DefaultPartitions int
	DefaultBufferSize int
	// Gate gates client RPCs on leadership and waits for replication; the
	// zero value serves everything (a standalone broker).
	Gate Gate
	// TLS, if non-nil, serves TLS (set ClientAuth to require client
	// certificates for mutual TLS).
	TLS *tls.Config
	// Extra registers additional RPC services on the same listener, by
	// name (e.g. the replication service a standby pulls from).
	Extra map[string]any
}

// Listen starts accepting connections on addr (e.g. ":9090") and serving RPC
// calls against broker, with no TLS and no replication. Accepts run in a
// single background goroutine that Close() joins.
func Listen(addr string, broker *Broker, defaultPartitions, defaultBufferSize int) (*Server, error) {
	return ListenWith(addr, broker, ServerOptions{DefaultPartitions: defaultPartitions, DefaultBufferSize: defaultBufferSize})
}

// ListenWith is Listen with options.
func ListenWith(addr string, broker *Broker, opts ServerOptions) (*Server, error) {
	var ln net.Listener
	var err error
	if opts.TLS != nil {
		ln, err = tls.Listen("tcp", addr, opts.TLS)
	} else {
		ln, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, err
	}

	rpcServer := rpc.NewServer()
	service := NewBrokerService(broker, opts.DefaultPartitions, opts.DefaultBufferSize)
	service.gate = opts.Gate
	if err := rpcServer.RegisterName("Broker", service); err != nil {
		_ = ln.Close()
		return nil, err
	}
	for name, svc := range opts.Extra {
		if err := rpcServer.RegisterName(name, svc); err != nil {
			_ = ln.Close()
			return nil, err
		}
	}

	s := &Server{
		listener: ln,
		rpc:      rpcServer,
		service:  service,
		conns:    make(map[net.Conn]struct{}),
		closed:   make(chan struct{}),
	}

	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

// Addr returns the address the server is listening on (useful when :0 was
// requested, e.g. in tests).
func (s *Server) Addr() string { return s.listener.Addr().String() }

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.closed:
				return
			default:
				// A transient accept error (e.g. too many open files): keep
				// serving rather than tearing the whole server down.
				continue
			}
		}
		s.connMu.Lock()
		s.conns[conn] = struct{}{}
		s.connMu.Unlock()

		// Close() closes every conn it finds registered at the moment it
		// takes connMu, then never revisits the map again. A connection
		// accepted concurrently with Close() registers itself (just
		// above) and can do so *after* that one pass already ran, in
		// which case Close() would never close it and its handler
		// goroutine would block forever reading - deadlocking Close()'s
		// WaitGroup.Wait. Checking s.closed here, after registering, is
		// enough to close the gap: since both this check and Close()'s
		// closing loop serialize on connMu, and close(s.closed) in
		// Close() happens-before its own connMu lock, this check is
		// guaranteed to observe s.closed as closed whenever Close()'s
		// loop already ran without seeing this conn.
		select {
		case <-s.closed:
			_ = conn.Close()
		default:
		}

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.rpc.ServeConn(conn)
			s.connMu.Lock()
			delete(s.conns, conn)
			s.connMu.Unlock()
		}()
	}
}

// Close stops accepting new connections, forcibly closes any open client
// connections (unblocking their in-flight Fetch long-polls), and waits for
// the accept loop and all connection handlers to return before returning
// itself. This guarantees Close leaves zero goroutines running.
func (s *Server) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.closed)
		err = s.listener.Close()

		s.connMu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.connMu.Unlock()

		s.wg.Wait()
	})
	return err
}
