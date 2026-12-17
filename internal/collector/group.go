package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"gputelemetry/internal/healthz"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
)

// GroupConfig configures RunGroup.
type GroupConfig struct {
	Client    *mq.Client
	Group     string
	Topic     string
	Member    string
	Session   time.Duration // lease; heartbeats every Session/3
	Writer    store.Writer
	Log       *slog.Logger
	Health    *healthz.Server
	Stats     *Counters
	BatchSize int
	// OnAssignment, if set, is called with each new assignment (metrics).
	OnAssignment func(generation int64, partitions []int)
}

// RunGroup consumes as a consumer-group member until ctx is done (returns
// nil, after leaving the group) or the broker connection is lost (returns
// the error; the caller redials and calls RunGroup again - the member then
// rejoins). The broker decides which partitions this member owns; on every
// rebalance the member stops its partition consumers gracefully (each
// finishes and acks the batch in hand) and starts consumers for the new
// assignment, fenced by generation so two members never share a partition.
func RunGroup(ctx context.Context, cfg GroupConfig) error {
	if cfg.Session <= 0 {
		cfg.Session = mq.DefaultSessionTimeout
	}
	log := cfg.Log.With("group", cfg.Group, "member", cfg.Member)

	join := func() (int64, []int, error) {
		jctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return cfg.Client.JoinGroup(jctx, cfg.Group, cfg.Topic, cfg.Member, cfg.Session)
	}
	gen, parts, err := join()
	if err != nil {
		return err
	}

	var (
		wg      sync.WaitGroup
		stop    context.CancelFunc
		connErr = make(chan error, 1)
	)
	start := func(generation int64, partitions []int) {
		sort.Ints(partitions)
		log.Info("consumer group assignment", "generation", generation, "partitions", partitions)
		if cfg.OnAssignment != nil {
			cfg.OnAssignment(generation, partitions)
		}
		cctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		stop = cancel
		for _, p := range partitions {
			pc := &PartitionConsumer{
				Consumer:  cfg.Client.NewGroupConsumer(cfg.Topic, p, cfg.Group, cfg.Member, generation),
				Writer:    cfg.Writer,
				Log:       log.With("partition", p),
				Health:    cfg.Health,
				Stats:     cfg.Stats,
				BatchSize: cfg.BatchSize,
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := pc.Run(cctx); err != nil && mq.IsConnectionLost(err) {
					select {
					case connErr <- err:
					default:
					}
				}
			}()
		}
	}
	stopAll := func() {
		if stop != nil {
			stop()
		}
		wg.Wait()
	}
	start(gen, parts)

	ticker := time.NewTicker(cfg.Session / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			stopAll()
			lctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = cfg.Client.LeaveGroup(lctx, cfg.Group, cfg.Member)
			cancel()
			log.Info("left consumer group")
			return nil
		case err := <-connErr:
			stopAll()
			return err
		case <-ticker.C:
		}
		cfg.Health.Beat()
		hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		ngen, nparts, err := cfg.Client.Heartbeat(hctx, cfg.Group, cfg.Member)
		cancel()
		switch {
		case err == nil:
		case mq.IsUnknownMember(err):
			// Our lease expired (e.g. a long GC pause or network blip):
			// stop, rejoin, start over with whatever we're given.
			log.Warn("group membership lost; rejoining")
			stopAll()
			ngen, nparts, err = join()
			if err != nil {
				return err
			}
			start(ngen, nparts)
			gen = ngen
			continue
		case mq.IsConnectionLost(err):
			stopAll()
			return err
		case errors.Is(err, context.Canceled):
			continue
		default:
			log.Warn("heartbeat failed", "err", err)
			continue
		}
		if ngen != gen {
			stopAll()
			start(ngen, nparts)
			gen = ngen
		}
	}
}

// MemberID builds a unique group member ID from a stable collector ID: the
// pod name alone could be reused by a restarted pod while the broker still
// holds the old member's lease, so a per-process suffix keeps them apart.
func MemberID(collectorID string) string {
	return fmt.Sprintf("%s-%d", collectorID, time.Now().UnixNano())
}
