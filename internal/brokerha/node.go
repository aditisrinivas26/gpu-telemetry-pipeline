// Package brokerha runs the mq broker as one node of a leader/standby pair.
//
// Every node listens on the same port and registers the same RPC services.
// The elected leader serves clients and replicates every state change
// (topic creation, publish with its offset, ack) to the standby, replying to
// a publish only after the standby holds it. The standby serves no client
// RPC (ErrNotLeader; in Kubernetes the leader also points the selector-less
// broker Service's EndpointSlice at itself, so clients don't reach the
// standby in the first place), pulls the leader's log, and keeps an mq.Snapshot of every
// unacknowledged message. When it becomes leader it restores that snapshot
// into its broker: every message that was buffered or in flight on the old
// leader becomes ready again (redelivered), so an acknowledged publish
// survives the failover. Clients reconnect on their own (ErrNotLeader and a
// dead connection both count as mq.IsConnectionLost).
//
// A node that loses leadership never tries to become a standby in place: it
// reports it on Lost and the process exits, so Kubernetes restarts it as a
// fresh standby. That keeps the state machine one-way and simple.
package brokerha

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/gob"
	"errors"
	"log/slog"
	"sync"
	"time"

	"gputelemetry/internal/ha"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/replication"
)

// Config configures a Node.
type Config struct {
	ListenAddr        string
	Topic             string
	Partitions        int
	BufferSize        int
	VisibilityTimeout time.Duration
	ServerTLS         *tls.Config // nil = plaintext
	ClientTLS         *tls.Config // for standby -> leader
	Elector           ha.Elector  // nil = standalone (always leader, no replication)
	Identity          string      // follower ID
	Log               *slog.Logger
}

// Node is one broker process.
type Node struct {
	cfg    Config
	broker *mq.Broker
	server *mq.Server
	log    *slog.Logger

	mu       sync.Mutex
	serving  bool
	leader   *replication.Leader
	state    mq.Snapshot // standby's copy of the leader's state
	follower *replication.Follower
	stopF    context.CancelFunc

	// Lost is closed if this node loses leadership; the process should exit.
	Lost chan struct{}
}

// Start opens the listener and, with an elector, begins campaigning.
func Start(ctx context.Context, cfg Config) (*Node, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	n := &Node{cfg: cfg, log: cfg.Log, Lost: make(chan struct{}),
		broker: mq.NewBroker(mq.WithVisibilityTimeout(cfg.VisibilityTimeout))}
	opts := mq.ServerOptions{DefaultPartitions: cfg.Partitions, DefaultBufferSize: cfg.BufferSize, TLS: cfg.ServerTLS}
	if cfg.Elector != nil {
		opts.Gate = mq.Gate{IsLeader: n.Serving, AwaitReplicated: n.awaitReplicated}
		opts.Extra = map[string]any{"Replication": &replication.Service{Get: n.currentLeader}}
	}
	srv, err := mq.ListenWith(cfg.ListenAddr, n.broker, opts)
	if err != nil {
		_ = n.broker.Close()
		return nil, err
	}
	n.server = srv

	if cfg.Elector == nil {
		if _, err := n.broker.CreateTopic(cfg.Topic, cfg.Partitions, cfg.BufferSize); err != nil {
			_ = n.Close()
			return nil, err
		}
		n.mu.Lock()
		n.serving = true
		n.mu.Unlock()
		return n, nil
	}

	n.startFollowing(ctx)
	go cfg.Elector.Run(ctx, n.onLead, n.onLose)
	return n, nil
}

// Broker returns the underlying broker (stats, draining).
func (n *Node) Broker() *mq.Broker { return n.broker }

// Addr returns the listen address.
func (n *Node) Addr() string { return n.server.Addr() }

// Serving reports whether this node is the leader and serving clients.
func (n *Node) Serving() bool { n.mu.Lock(); defer n.mu.Unlock(); return n.serving }

// InSyncStandbys returns how many standbys currently replicate
// synchronously (0 when standalone or a standby).
func (n *Node) InSyncStandbys() int {
	if l := n.currentLeader(); l != nil {
		return l.InSync()
	}
	return 0
}

// SyncedEpoch is the leader epoch this node last fully replicated from (0 if
// never); used to decide whether it may take over (ha.Config.Eligible).
func (n *Node) SyncedEpoch() int64 {
	n.mu.Lock()
	f := n.follower
	n.mu.Unlock()
	if f == nil {
		return 0
	}
	return f.SyncedEpoch()
}

// StandbySynced reports whether this standby has a complete copy.
func (n *Node) StandbySynced() bool {
	n.mu.Lock()
	f := n.follower
	n.mu.Unlock()
	return f != nil && f.Synced()
}

func (n *Node) currentLeader() *replication.Leader {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leader
}

func (n *Node) awaitReplicated(ctx context.Context) error {
	l := n.currentLeader()
	if l == nil {
		return mq.ErrNotLeader
	}
	if err := l.Await(ctx); err != nil {
		if errors.Is(err, replication.ErrNotLeader) {
			return mq.ErrNotLeader
		}
		return err
	}
	return nil
}

func encodeOp(op mq.Op) []byte {
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(op)
	return buf.Bytes()
}

func (n *Node) startFollowing(ctx context.Context) {
	fctx, cancel := context.WithCancel(ctx)
	f := &replication.Follower{
		ID: n.cfg.Identity,
		Connect: func(ctx context.Context) (replication.Caller, func(), error) {
			_, addr := n.cfg.Elector.Leader()
			if addr == "" || n.cfg.Elector.IsLeader() {
				return nil, nil, errors.New("brokerha: no leader known yet")
			}
			c, err := mq.DialTLS(addr, n.cfg.ClientTLS)
			if err != nil {
				return nil, nil, err
			}
			return c, func() { _ = c.Close() }, nil
		},
		Reset: func() error { n.mu.Lock(); n.state = mq.Snapshot{}; n.mu.Unlock(); return nil },
		ApplySnapshot: func(chunk []byte) error {
			var s mq.Snapshot
			if err := gob.NewDecoder(bytes.NewReader(chunk)).Decode(&s); err != nil {
				return err
			}
			n.mu.Lock()
			n.state = s
			n.mu.Unlock()
			n.log.Info("standby loaded leader snapshot", "pending_messages", s.PendingMessages())
			return nil
		},
		Apply: func(data []byte) error {
			var op mq.Op
			if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&op); err != nil {
				return err
			}
			n.mu.Lock()
			n.state.Apply(op)
			n.mu.Unlock()
			return nil
		},
	}
	n.mu.Lock()
	n.follower, n.stopF = f, cancel
	n.mu.Unlock()
	go f.Run(fctx)
}

// onLead promotes this node: stop following, restore the replicated state,
// start replicating our own changes, and serve.
func (n *Node) onLead(epoch int64) {
	n.mu.Lock()
	if n.stopF != nil {
		n.stopF()
	}
	state := n.state
	n.mu.Unlock()

	if err := n.broker.Restore(state); err != nil {
		n.log.Error("restore replicated state failed", "err", err)
	}
	if _, err := n.broker.EnsureTopic(n.cfg.Topic, n.cfg.Partitions, n.cfg.BufferSize); err != nil {
		n.log.Error("ensure topic failed", "err", err)
	}
	leader := replication.NewLeader(epoch, func(cursor []byte) ([]byte, []byte, bool, uint64, error) {
		// Capture the log position *before* the state: everything after it
		// is replayed on top, and Snapshot.Apply is idempotent, so the cut
		// needs no lock (see mq.Topic's publish hook ordering).
		seq := n.currentLeader().Seq()
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(n.broker.Snapshot()); err != nil {
			return nil, nil, false, 0, err
		}
		return buf.Bytes(), nil, true, seq, nil
	})
	n.mu.Lock()
	n.leader = leader
	n.mu.Unlock()
	n.broker.SetReplicationHook(func(op mq.Op) { leader.Append(encodeOp(op)) })
	n.mu.Lock()
	n.serving = true
	n.mu.Unlock()
	n.log.Info("broker is leader; serving clients", "epoch", epoch, "restored_messages", state.PendingMessages())
}

func (n *Node) onLose() {
	n.mu.Lock()
	wasServing := n.serving
	n.serving = false
	if n.leader != nil {
		n.leader.Close()
	}
	n.mu.Unlock()
	if wasServing {
		select {
		case <-n.Lost:
		default:
			close(n.Lost)
		}
	}
}

// Close stops serving and releases resources. With an elector, the lease is
// released first so the standby takes over immediately.
func (n *Node) Close() error {
	if n.cfg.Elector != nil && n.Serving() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = n.cfg.Elector.Release(ctx)
		cancel()
	}
	n.mu.Lock()
	n.serving = false
	if n.leader != nil {
		n.leader.Close()
	}
	if n.stopF != nil {
		n.stopF()
	}
	n.mu.Unlock()
	err := n.server.Close()
	_ = n.broker.Close()
	return err
}
