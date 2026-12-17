package mq

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"
)

func union(parts ...[]int) []int {
	var all []int
	for _, p := range parts {
		all = append(all, p...)
	}
	sort.Ints(all)
	return all
}

func TestGroupAssignsDisjointPartitionsAndRebalances(t *testing.T) {
	server, broker := startTestServer(t)
	ctx := context.Background()
	c, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.EnsureTopic(ctx, "g", 4, 16); err != nil {
		t.Fatal(err)
	}

	_, pa, err := c.JoinGroup(ctx, "collectors", "g", "a", time.Minute)
	if err != nil || len(pa) != 4 {
		t.Fatalf("sole member should own all 4 partitions: %v %v", pa, err)
	}
	gen, pb, _ := c.JoinGroup(ctx, "collectors", "g", "b", time.Minute)
	_, pa, _ = c.Heartbeat(ctx, "collectors", "a")
	if len(pa) != 2 || len(pb) != 2 || fmtInts(union(pa, pb)) != "[0 1 2 3]" {
		t.Fatalf("two members should split 2/2 disjointly: a=%v b=%v", pa, pb)
	}

	// Fencing: a fetch with a stale generation, or for a partition the
	// member doesn't own, is refused.
	stale := c.NewGroupConsumer("g", pa[0], "collectors", "a", gen-1)
	if _, err := stale.NextBatch(ctx, 1); !IsNotAssigned(err) {
		t.Fatalf("stale generation fetch: %v", err)
	}
	wrong := c.NewGroupConsumer("g", pb[0], "collectors", "a", gen)
	if _, err := wrong.NextBatch(ctx, 1); !IsNotAssigned(err) {
		t.Fatalf("fetch of another member's partition: %v", err)
	}

	if err := c.LeaveGroup(ctx, "collectors", "b"); err != nil {
		t.Fatal(err)
	}
	_, pa, _ = c.Heartbeat(ctx, "collectors", "a")
	if len(pa) != 4 {
		t.Fatalf("after b leaves, a should own everything: %v", pa)
	}
	if _, _, err := c.Heartbeat(ctx, "collectors", "b"); !IsUnknownMember(err) {
		t.Fatalf("departed member heartbeat: %v", err)
	}
	if gi := broker.Groups(); len(gi) != 1 || gi[0].Generation < 3 {
		t.Fatalf("groups: %+v", gi)
	}
}

// TestExpiredMemberIsReassignedAndItsBatchRedelivered: a member that stops
// heartbeating (crashed) loses its partitions to the survivor, and the
// batch it had in flight is redelivered at once - not after the (here
// deliberately long) visibility timeout.
func TestExpiredMemberIsReassignedAndItsBatchRedelivered(t *testing.T) {
	broker := NewBroker(WithVisibilityTimeout(time.Hour))
	defer broker.Close()
	server, err := Listen("127.0.0.1:0", broker, 1, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	ctx := context.Background()
	c, _ := Dial(server.Addr())
	defer c.Close()
	topic, _ := broker.EnsureTopic("g", 1, 16)
	for i := 0; i < 3; i++ {
		_, _ = topic.PublishToPartition(ctx, 0, "k", []byte("x"))
	}

	gen, parts, _ := c.JoinGroup(ctx, "grp", "g", "dying", 600*time.Millisecond)
	if len(parts) != 1 {
		t.Fatalf("parts=%v", parts)
	}
	got, err := c.NewGroupConsumer("g", 0, "grp", "dying", gen).NextBatch(ctx, 10)
	if err != nil || len(got) != 3 {
		t.Fatalf("fetch: %d %v", len(got), err)
	}
	_, _, _ = c.JoinGroup(ctx, "grp", "g", "survivor", time.Minute)

	// "dying" never heartbeats again.
	deadline := time.Now().Add(5 * time.Second)
	var sgen int64
	var sparts []int
	for time.Now().Before(deadline) {
		sgen, sparts, _ = c.Heartbeat(ctx, "grp", "survivor")
		if len(sparts) == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(sparts) != 1 {
		t.Fatal("survivor never got the dead member's partition")
	}
	fctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	again, err := c.NewGroupConsumer("g", 0, "grp", "survivor", sgen).NextBatch(fctx, 10)
	if err != nil || len(again) != 3 {
		t.Fatalf("dead member's in-flight batch should be redelivered immediately: %d, %v", len(again), err)
	}
}

func TestJoinUnknownTopicAndMismatchedTopic(t *testing.T) {
	b := NewBroker()
	defer b.Close()
	if _, _, err := b.groups.Join("g", "missing", "m", 0); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("join unknown topic: %v", err)
	}
	_, _ = b.CreateTopic("t1", 2, 4)
	_, _ = b.CreateTopic("t2", 2, 4)
	if _, _, err := b.groups.Join("g", "t1", "m", 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.groups.Join("g", "t2", "m2", 0); err == nil {
		t.Fatal("a group must stay bound to one topic")
	}
}

func fmtInts(v []int) string {
	s := "["
	for i, x := range v {
		if i > 0 {
			s += " "
		}
		s += string(rune('0' + x))
	}
	return s + "]"
}
