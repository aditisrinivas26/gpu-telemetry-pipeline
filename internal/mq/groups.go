package mq

import (
	"errors"
	"sort"
	"sync"
	"time"
)

// Consumer groups replace static --shard-index assignment for collectors:
// members Join a group, the broker assigns each a disjoint set of the
// topic's partitions, and members Heartbeat to keep their lease. When a
// member joins, leaves, or stops heartbeating for its session timeout, the
// broker bumps the group's generation and reassigns. Collectors in a group
// therefore need no index at all, so they can run as one Deployment that an
// HPA (or KEDA, on queue depth) scales freely.
//
// Fencing: a group fetch carries the member's generation, and is refused
// (ErrNotAssigned) unless the member owns that partition in the current
// generation, so two members can never consume one partition concurrently
// after a rebalance. A member whose lease expires has its in-flight messages
// redelivered immediately rather than after the visibility timeout.

var (
	// ErrUnknownMember: the member isn't (or is no longer) in the group -
	// it must Join again.
	ErrUnknownMember = errors.New("mq: unknown group member")
	// ErrNotAssigned: the partition isn't assigned to this member in the
	// group's current generation - refresh the assignment via Heartbeat.
	ErrNotAssigned = errors.New("mq: partition not assigned to this member")
)

// DefaultSessionTimeout is how long a group member may go without a
// heartbeat before it is considered dead and its partitions reassigned.
const DefaultSessionTimeout = 15 * time.Second

type groupMember struct {
	id       string
	lastSeen time.Time
	session  time.Duration
}

type group struct {
	topic      string
	generation int64
	members    map[string]*groupMember
	assignment map[string][]int // member -> partitions
}

type groupCoordinator struct {
	broker *Broker
	mu     sync.Mutex
	groups map[string]*group
	stop   chan struct{}
	wg     sync.WaitGroup
	now    func() time.Time
}

func newGroupCoordinator(b *Broker) *groupCoordinator {
	c := &groupCoordinator{broker: b, groups: map[string]*group{}, stop: make(chan struct{}), now: time.Now}
	c.wg.Add(1)
	go c.expireLoop()
	return c
}

func (c *groupCoordinator) close() {
	select {
	case <-c.stop:
	default:
		close(c.stop)
	}
	c.wg.Wait()
}

func (c *groupCoordinator) expireLoop() {
	defer c.wg.Done()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			c.expire()
		}
	}
}

// expire removes members whose session lapsed and rebalances their groups.
func (c *groupCoordinator) expire() {
	now := c.now()
	var released []struct{ topic, member string }
	c.mu.Lock()
	for _, g := range c.groups {
		changed := false
		for id, m := range g.members {
			if now.Sub(m.lastSeen) > m.session {
				delete(g.members, id)
				released = append(released, struct{ topic, member string }{g.topic, id})
				changed = true
			}
		}
		if changed {
			c.rebalanceLocked(g)
		}
	}
	c.mu.Unlock()
	for _, r := range released {
		if t, err := c.broker.Topic(r.topic); err == nil {
			t.releaseConsumer(r.member)
		}
	}
}

// rebalanceLocked reassigns partitions round-robin over the sorted member
// IDs (deterministic, and identical to the static AssignPartitions scheme
// with index = rank) and bumps the generation.
func (c *groupCoordinator) rebalanceLocked(g *group) {
	g.generation++
	g.assignment = map[string][]int{}
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	t, err := c.broker.Topic(g.topic)
	if err != nil || len(ids) == 0 {
		return
	}
	for i, id := range ids {
		g.assignment[id] = AssignPartitions(t.NumPartitions(), i, len(ids))
	}
}

// Join adds (or refreshes) member in group for topic and returns the
// current generation and the member's partitions.
func (c *groupCoordinator) Join(groupName, topic, member string, session time.Duration) (int64, []int, error) {
	if session <= 0 {
		session = DefaultSessionTimeout
	}
	if _, err := c.broker.Topic(topic); err != nil {
		return 0, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[groupName]
	if !ok {
		g = &group{topic: topic, members: map[string]*groupMember{}}
		c.groups[groupName] = g
	}
	if g.topic != topic {
		return 0, nil, errors.New("mq: group already bound to topic " + g.topic)
	}
	if m, ok := g.members[member]; ok {
		m.lastSeen, m.session = c.now(), session
	} else {
		g.members[member] = &groupMember{id: member, lastSeen: c.now(), session: session}
		c.rebalanceLocked(g)
	}
	return g.generation, append([]int(nil), g.assignment[member]...), nil
}

// Heartbeat renews member's lease and returns the current assignment.
func (c *groupCoordinator) Heartbeat(groupName, member string) (int64, []int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[groupName]
	if !ok {
		return 0, nil, ErrUnknownMember
	}
	m, ok := g.members[member]
	if !ok {
		return 0, nil, ErrUnknownMember
	}
	m.lastSeen = c.now()
	return g.generation, append([]int(nil), g.assignment[member]...), nil
}

// Leave removes member, rebalances, and redelivers its in-flight messages.
func (c *groupCoordinator) Leave(groupName, member string) {
	c.mu.Lock()
	g, ok := c.groups[groupName]
	var topic string
	if ok {
		if _, in := g.members[member]; in {
			delete(g.members, member)
			c.rebalanceLocked(g)
			topic = g.topic
		}
	}
	c.mu.Unlock()
	if topic != "" {
		if t, err := c.broker.Topic(topic); err == nil {
			t.releaseConsumer(member)
		}
	}
}

// owns reports whether member owns partition in generation (the current
// one). Used to fence group fetches.
func (c *groupCoordinator) owns(groupName, member string, generation int64, partition int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[groupName]
	if !ok {
		return ErrUnknownMember
	}
	if _, ok := g.members[member]; !ok {
		return ErrUnknownMember
	}
	if generation != g.generation {
		return ErrNotAssigned
	}
	for _, p := range g.assignment[member] {
		if p == partition {
			return nil
		}
	}
	return ErrNotAssigned
}

// GroupInfo describes a group's members and assignment (for /stats and
// tests).
type GroupInfo struct {
	Name       string
	Topic      string
	Generation int64
	Assignment map[string][]int
}

// Groups returns a snapshot of every consumer group.
func (b *Broker) Groups() []GroupInfo {
	c := b.groups
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]GroupInfo, 0, len(c.groups))
	for name, g := range c.groups {
		a := map[string][]int{}
		for k, v := range g.assignment {
			a[k] = append([]int(nil), v...)
		}
		out = append(out, GroupInfo{Name: name, Topic: g.topic, Generation: g.generation, Assignment: a})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
