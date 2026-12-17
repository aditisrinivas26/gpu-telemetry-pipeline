// Package apiha runs cmd/api as one replica of a leader/standby set, so the
// API is no longer a single point of failure.
//
// Every replica serves reads from its own store (its own WAL on its own
// PVC - a StatefulSet volumeClaimTemplate, so the single-writer-per-WAL
// invariant still holds). Writes have exactly one entry point, the elected
// leader:
//
//   - On the leader, an ingest batch is applied locally (WAL fsync), appended
//     to the replication log, and acknowledged only once every in-sync
//     standby holds it (replication.Leader.Await).
//   - On a standby, ingest is forwarded to the leader over the internal
//     (m)TLS connection, so collectors can write to any replica through the
//     ordinary Service.
//   - A standby pulls the leader's log and applies it to its own store.
//     After (re)connecting to a leader it first copies the leader's retained
//     window page by page (idempotent merges - Put dedupes) and only then
//     reports ready, so a replica never serves reads with a hole in them.
//
// On failover a standby that was in sync already holds every acknowledged
// write and simply starts accepting them. A node that loses leadership
// reports it on Lost; the process exits and restarts as a standby.
package apiha

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"gputelemetry/internal/ha"
	"gputelemetry/internal/replication"
	"gputelemetry/internal/store"
)

// Store is what a node replicates into: a store.PersistentStore or
// store.MemoryStore.
type Store interface {
	store.Reader
	store.BatchWriter
	Page(cursor string, max int) ([]store.Entry, string, bool)
}

// Config configures a Node.
type Config struct {
	Store           Store
	Elector         ha.Elector
	Identity        string
	ReplicationAddr string // listen address for the replication RPC
	APIPort         int    // the leader's HTTP port, for forwarding
	// HTTPAddrFor maps the leader's replication address to its HTTP
	// address; nil means "same host, APIPort" (always true in-cluster).
	HTTPAddrFor func(replicationAddr string) string
	ServerTLS   *tls.Config
	ClientTLS   *tls.Config // standby -> leader (replication and forwarding)
	Log         *slog.Logger
}

// Node is one api replica.
type Node struct {
	cfg  Config
	log  *slog.Logger
	repl *replication.Server

	mu       sync.Mutex
	leader   *replication.Leader
	leading  bool
	follower *replication.Follower
	stopF    context.CancelFunc
	fwd      *store.HTTPWriter
	fwdAddr  string

	Lost chan struct{}
}

// Start opens the replication listener and begins campaigning.
func Start(ctx context.Context, cfg Config) (*Node, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	n := &Node{cfg: cfg, log: cfg.Log, Lost: make(chan struct{})}
	srv, err := replication.Serve(cfg.ReplicationAddr, cfg.ServerTLS, &replication.Service{Get: n.currentLeader})
	if err != nil {
		return nil, err
	}
	n.repl = srv
	n.startFollowing(ctx)
	go cfg.Elector.Run(ctx, n.onLead, n.onLose)
	return n, nil
}

// ReplicationAddr returns the replication listener's address.
func (n *Node) ReplicationAddr() string { return n.repl.Addr() }

// Leading reports whether this replica is the write leader.
func (n *Node) Leading() bool { n.mu.Lock(); defer n.mu.Unlock(); return n.leading }

// Ready reports whether this replica may serve reads: the leader always,
// a standby once it holds a complete copy.
func (n *Node) Ready() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leading || (n.follower != nil && n.follower.Synced())
}

// SyncedEpoch is the leader epoch this replica last fully replicated from
// (0 if never); used to decide whether it may take over.
func (n *Node) SyncedEpoch() int64 {
	n.mu.Lock()
	f := n.follower
	n.mu.Unlock()
	if f == nil {
		return 0
	}
	return f.SyncedEpoch()
}

// InSyncStandbys returns how many standbys replicate synchronously.
func (n *Node) InSyncStandbys() int {
	if l := n.currentLeader(); l != nil {
		return l.InSync()
	}
	return 0
}

func (n *Node) currentLeader() *replication.Leader {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.leading {
		return nil
	}
	return n.leader
}

// ErrNoLeader: a standby can't forward a write because no leader is known.
var ErrNoLeader = errors.New("apiha: no api leader available")

// Put implements store.Writer.
func (n *Node) Put(ctx context.Context, e store.Entry) error {
	return n.PutBatch(ctx, []store.Entry{e})
}

// PutBatch is the single write path (see the package doc).
func (n *Node) PutBatch(ctx context.Context, entries []store.Entry) error {
	if l := n.currentLeader(); l != nil {
		if err := n.cfg.Store.PutBatch(ctx, entries); err != nil {
			return err
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(entries); err != nil {
			return err
		}
		l.Append(buf.Bytes())
		return l.Await(ctx)
	}
	w, err := n.forwarder()
	if err != nil {
		return err
	}
	return w.PutBatch(ctx, entries)
}

// forwarder returns an HTTP writer aimed at the current leader.
func (n *Node) forwarder() (*store.HTTPWriter, error) {
	_, addr := n.cfg.Elector.Leader()
	if addr == "" || n.cfg.Elector.IsLeader() {
		return nil, ErrNoLeader
	}
	var target string
	if n.cfg.HTTPAddrFor != nil {
		target = n.cfg.HTTPAddrFor(addr)
	} else {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("apiha: bad leader address %q: %w", addr, err)
		}
		target = net.JoinHostPort(host, strconv.Itoa(n.cfg.APIPort))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fwd == nil || n.fwdAddr != target {
		scheme := "http"
		if n.cfg.ClientTLS != nil {
			scheme = "https"
		}
		n.fwd = store.NewHTTPWriterTLS(scheme+"://"+target, 5*time.Second, n.cfg.ClientTLS)
		n.fwdAddr = target
	}
	return n.fwd, nil
}

func (n *Node) startFollowing(ctx context.Context) {
	fctx, cancel := context.WithCancel(ctx)
	f := &replication.Follower{
		ID: n.cfg.Identity,
		Connect: func(ctx context.Context) (replication.Caller, func(), error) {
			_, addr := n.cfg.Elector.Leader()
			if addr == "" || n.cfg.Elector.IsLeader() {
				return nil, nil, ErrNoLeader
			}
			return replication.Dial(addr, n.cfg.ClientTLS)
		},
		// The local store is merged into, never wiped: Put dedupes, so a
		// re-snapshot just fills gaps. (Wiping would throw away the
		// replica's own WAL history on every leader change.)
		Reset:         func() error { return nil },
		ApplySnapshot: n.applyBatch,
		Apply:         n.applyBatch,
		OnSynced:      func() { n.log.Info("api standby in sync with leader; serving reads") },
	}
	n.mu.Lock()
	n.follower, n.stopF = f, cancel
	n.mu.Unlock()
	go f.Run(fctx)
}

func (n *Node) applyBatch(data []byte) error {
	var entries []store.Entry
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&entries); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	return n.cfg.Store.PutBatch(context.Background(), entries)
}

func (n *Node) onLead(epoch int64) {
	n.mu.Lock()
	if n.stopF != nil {
		n.stopF()
	}
	n.mu.Unlock()
	var leader *replication.Leader
	leader = replication.NewLeader(epoch, func(cursor []byte) ([]byte, []byte, bool, uint64, error) {
		var seq uint64
		if cursor == nil {
			seq = leader.Seq() // position before the first page; see Store.Page
		}
		page, next, done := n.cfg.Store.Page(string(cursor), 5000)
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(page); err != nil {
			return nil, nil, false, 0, err
		}
		return buf.Bytes(), []byte(next), done, seq, nil
	})
	n.mu.Lock()
	n.leader, n.leading = leader, true
	n.mu.Unlock()
	n.log.Info("api replica is leader; accepting writes", "epoch", epoch)
}

func (n *Node) onLose() {
	n.mu.Lock()
	was := n.leading
	n.leading = false
	if n.leader != nil {
		n.leader.Close()
	}
	n.mu.Unlock()
	if was {
		select {
		case <-n.Lost:
		default:
			close(n.Lost)
		}
	}
}

// Close releases leadership (so a standby takes over immediately) and stops
// replication.
func (n *Node) Close() error {
	if n.Leading() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = n.cfg.Elector.Release(ctx)
		cancel()
	}
	n.mu.Lock()
	n.leading = false
	if n.leader != nil {
		n.leader.Close()
	}
	if n.stopF != nil {
		n.stopF()
	}
	n.mu.Unlock()
	return n.repl.Close()
}
