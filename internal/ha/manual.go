package ha

import (
	"context"
	"sync"
	"time"
)

// ManualLease is an in-memory election controlled by the caller - for
// tests and local experiments of HA components without Kubernetes.
type ManualLease struct {
	mu     sync.Mutex
	holder string
	epoch  int64
	addrs  map[string]string
}

// NewManualLease returns an election nobody holds yet.
func NewManualLease() *ManualLease { return &ManualLease{addrs: map[string]string{}} }

// Promote makes id the leader (bumping the epoch); "" means nobody.
func (l *ManualLease) Promote(id string) { l.mu.Lock(); l.holder = id; l.epoch++; l.mu.Unlock() }

// SetAddress records a candidate's advertised address.
func (l *ManualLease) SetAddress(id, addr string) { l.mu.Lock(); l.addrs[id] = addr; l.mu.Unlock() }

// Candidate returns an Elector for id.
func (l *ManualLease) Candidate(id string) *Manual { return &Manual{l: l, id: id} }

// Manual is a candidate in a ManualLease.
type Manual struct {
	l       *ManualLease
	id      string
	mu      sync.Mutex
	leading bool
	epoch   int64
}

// Run polls the lease every 20ms.
func (m *Manual) Run(ctx context.Context, onLead func(int64), onLose func()) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		m.l.mu.Lock()
		holder, epoch := m.l.holder, m.l.epoch
		m.l.mu.Unlock()
		m.mu.Lock()
		was := m.leading
		m.leading = holder == m.id
		if m.leading {
			m.epoch = epoch
		}
		now := m.leading
		m.mu.Unlock()
		if now && !was && onLead != nil {
			onLead(epoch)
		} else if was && !now && onLose != nil {
			onLose()
		}
	}
}

func (m *Manual) IsLeader() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.leading }
func (m *Manual) Epoch() int64   { m.mu.Lock(); defer m.mu.Unlock(); return m.epoch }
func (m *Manual) Leader() (string, string) {
	m.l.mu.Lock()
	defer m.l.mu.Unlock()
	return m.l.holder, m.l.addrs[m.l.holder]
}
func (m *Manual) Release(context.Context) error { return nil }
