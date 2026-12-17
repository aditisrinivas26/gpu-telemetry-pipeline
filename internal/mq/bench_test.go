package mq

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// Benchmarks for docs/DESIGN_ANALYSIS.md's scale analysis. Run with:
//
//	go test -run '^$' -bench . -benchmem ./internal/mq/
//
// They separate what is genuinely nanosecond-scale in this queue (an
// atomic add, a key hash, an in-process channel handoff) from what is not
// (a net/rpc round trip over TCP, even on loopback).

var payload = []byte("2026-12-16T20:00:00.000000000Z,DCGM_FI_DEV_GPU_UTIL,0,nvidia0,GPU-5fd4f087-86f3-7a43-b711-4771313afc50,NVIDIA H100 80GB HBM3,mtv5-dgx1-hgpu-031,,,,42,\"DCGM_FI_DRIVER_VERSION=535.129.03\"\n")

func BenchmarkAtomicAdd(b *testing.B) {
	var n atomic.Int64
	for i := 0; i < b.N; i++ {
		n.Add(1)
	}
}

func BenchmarkMutexLockUnlock(b *testing.B) {
	var mu sync.Mutex
	for i := 0; i < b.N; i++ {
		mu.Lock()
		mu.Unlock() //nolint:staticcheck // measuring the empty critical section is the point
	}
}

func BenchmarkPartitionFor(b *testing.B) {
	key := "mtv5-dgx1-hgpu-031/3"
	for i := 0; i < b.N; i++ {
		_ = partitionFor(key, 10)
	}
}

// BenchmarkInProcessPublishNext: one producer, one consumer, same process -
// the floor for this queue's per-message cost (channel handoff + offset
// lock + counters), with no serialization or network at all.
func BenchmarkInProcessPublishNext(b *testing.B) {
	br := NewBroker()
	defer br.Close()
	topic, _ := br.CreateTopic("t", 1, 1024)
	c, _ := topic.Subscribe(0, "c")
	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		for i := 0; i < b.N; i++ {
			msg, _ := c.Next(ctx)
			c.Ack(msg)
		}
		close(done)
	}()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = topic.PublishToPartition(ctx, 0, "k", payload)
	}
	<-done
}

// BenchmarkInProcessParallel10Partitions: GOMAXPROCS producers spread over
// 10 partitions, one consumer per partition draining in batches of 100.
func BenchmarkInProcessParallel10Partitions(b *testing.B) {
	br := NewBroker()
	defer br.Close()
	topic, _ := br.CreateTopic("t", 10, 1024)
	ctx, cancel := context.WithCancel(context.Background())
	var consumed atomic.Int64
	var wg sync.WaitGroup
	for p := 0; p < 10; p++ {
		c, _ := topic.Subscribe(p, "c")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch, err := c.NextBatch(ctx, 100)
				if err != nil {
					return
				}
				consumed.Add(int64(len(batch)))
				c.AckN(len(batch))
			}
		}()
	}
	keys := []string{"h1/0", "h1/1", "h2/0", "h2/1", "h3/0", "h3/1", "h4/0", "h4/1", "h5/0", "h5/1", "h6/0", "h7/0"}
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = topic.Publish(ctx, keys[i%len(keys)], payload)
			i++
		}
	})
	for consumed.Load() < int64(b.N) {
		runtime.Gosched()
	}
	b.StopTimer()
	cancel()
	wg.Wait()
}

func startBenchServer(b *testing.B, partitions, buffer int) (*Server, *Broker) {
	b.Helper()
	br := NewBroker()
	srv, err := Listen("127.0.0.1:0", br, partitions, buffer)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = srv.Close() })
	return srv, br
}

// drainLocally consumes every published message in-process so RPC
// publish benchmarks measure the producer path, not backpressure.
func drainLocally(b *testing.B, br *Broker, topic string, partitions int) func() {
	t, _ := br.EnsureTopic(topic, partitions, 4096)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for p := 0; p < t.NumPartitions(); p++ {
		c, _ := t.Subscribe(p, "drain")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch, err := c.NextBatch(ctx, 1000)
				if err != nil {
					return
				}
				c.AckN(len(batch))
			}
		}()
	}
	return func() { cancel(); wg.Wait() }
}

// BenchmarkRPCPublish: one net/rpc round trip (gob encode, TCP loopback,
// broker enqueue, reply) per message - the streamer's path.
func BenchmarkRPCPublish(b *testing.B) {
	srv, br := startBenchServer(b, 10, 4096)
	stop := drainLocally(b, br, "t", 10)
	defer stop()
	client, err := Dial(srv.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := client.Publish(ctx, "t", "h/0", payload); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRPCPublishParallel: many goroutines sharing one connection
// (net/rpc pipelines concurrent calls over it).
func BenchmarkRPCPublishParallel(b *testing.B) {
	srv, br := startBenchServer(b, 10, 4096)
	stop := drainLocally(b, br, "t", 10)
	defer stop()
	client, err := Dial(srv.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	b.SetBytes(int64(len(payload)))
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, _ = client.Publish(ctx, "t", "h/0", payload)
		}
	})
}

func benchmarkRPCPublishBatch(b *testing.B, size int) {
	srv, br := startBenchServer(b, 10, 4096)
	stop := drainLocally(b, br, "t", 10)
	defer stop()
	client, err := Dial(srv.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	batch := make([]KeyValue, size)
	for i := range batch {
		batch[i] = KeyValue{Key: "h/" + string(rune('0'+i%10)), Value: payload}
	}
	ctx := context.Background()
	b.SetBytes(int64(len(payload) * size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.PublishBatch(ctx, "t", batch); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkRPCPublishBatch10(b *testing.B)   { benchmarkRPCPublishBatch(b, 10) }
func BenchmarkRPCPublishBatch100(b *testing.B)  { benchmarkRPCPublishBatch(b, 100) }
func BenchmarkRPCPublishBatch1000(b *testing.B) { benchmarkRPCPublishBatch(b, 1000) }

func benchmarkRPCFetchAck(b *testing.B, batch int) {
	srv, br := startBenchServer(b, 1, 8192)
	topic, _ := br.EnsureTopic("t", 1, 8192)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			if _, err := topic.PublishToPartition(ctx, 0, "k", payload); err != nil {
				return
			}
		}
	}()
	client, err := Dial(srv.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	c := client.NewConsumer("t", 0, "c")
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for got := 0; got < b.N; {
		msgs, err := c.NextBatch(context.Background(), min(batch, b.N-got))
		if err != nil {
			b.Fatal(err)
		}
		if err := c.AckBatch(context.Background(), msgs); err != nil {
			b.Fatal(err)
		}
		got += len(msgs)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

// BenchmarkRPCFetchAck1 is the original collector path: one Fetch RPC and
// one Ack RPC per message. ns/op here is per message.
func BenchmarkRPCFetchAck1(b *testing.B)   { benchmarkRPCFetchAck(b, 1) }
func BenchmarkRPCFetchAck100(b *testing.B) { benchmarkRPCFetchAck(b, 100) }
