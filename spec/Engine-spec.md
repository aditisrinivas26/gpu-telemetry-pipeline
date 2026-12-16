# Specification 1: Core Engine, Custom MQ, Streamer & Collector

## 1. Project Layout & Build Targets (`Makefile`)
- **Module**: `github.com/your-username/gpu-telemetry-pipeline` (Go 1.22+)
- **Entrypoints**:
  - `cmd/streamer/main.go`
  - `cmd/collector/main.go`
  - `cmd/api/main.go`
- **Internal Packages**:
  - `internal/mq`: Custom pure-Go message queue
  - `internal/telemetry`: CSV parser and continuous loop streamer
  - `internal/store`: Concurrency-safe in-memory telemetry store
- **Artifacts & Specs**:
  - `deployments/docker/`
  - `deployments/helm/`
  - `api/` (auto-generated OpenAPI/Swagger files)
  - `data/` (CSV input files)
- **Required `Makefile` Targets**:
  - `build`: Compiles `streamer`, `collector`, and `api` binaries into `bin/`.
  - `test`: Runs `go test -race -cover ./...` and prints package coverage.
  - `openapi`: Auto-generates OpenAPI specification into `api/`.
  - `docker-build`: Builds multi-stage Docker images for `streamer`, `collector`, and `api`.

## 2. Custom Message Queue (`internal/mq`)
- **Zero External Dependencies**: Must NOT use Kafka, RabbitMQ, ZeroMQ, NATS, Redis, or any third-party broker. Pure Go standard library concurrency primitives (`chan`, `sync`, `context`).
- **Scaling & Partitioning**:
  - Supports multiple topics and configurable partition count (default >= 10) so up to **10 Streamer** producers and **10 Collector** consumers operate concurrently.
  - Consumer group / partition assignment ensures each message is processed once per consumer group without duplicate delivery across scaled Collector instances.
- **Bounded Memory & Backpressure**:
  - Each partition uses a fixed-capacity buffered channel (`BufferSize`, configurable).
  - `Publish(ctx, topic, key, payload)` blocks when full and returns `ctx.Err()` (`context.DeadlineExceeded` or `context.Canceled`) if context expires—never grows memory unboundedly.
- **Delivery Semantics & Lifecycle**:
  - Explicit message acknowledgement (`Ack()`) and error/nack handling.
  - Idempotent `Close()` drains/unblocks pending producers and consumers cleanly with **zero goroutine leaks**.

## 3. Telemetry Streamer (`internal/telemetry`, `cmd/streamer`)
- **CSV Schema** (12 columns):
  `timestamp,metric_name,gpu_id,device,uuid,modelName,Hostname,container,pod,namespace,value,labels_raw`
- **Continuous Loop & Timestamp Replacement**:
  - Streams rows continuously in a loop (`--loop=true` by default).
  - Replaces **only** `timestamp` with current UTC time (`time.Now().UTC().Format(time.RFC3339)`).
  - Preserves all other 11 columns byte-for-byte without mutation.
- **Sharding & Scaling**:
  - Configurable emission interval (`--interval`, e.g., `100ms` or `1s`).
  - Deterministic sharding across `TOTAL_INSTANCES` (1..10) using `INSTANCE_ID` (0..N-1) hashed on `Hostname` or `gpu_id` so scaled Streamer replicas partition work cleanly.
- **Graceful Shutdown**:
  - Listens for `SIGINT` and `SIGTERM`, stops reading, flushes in-flight messages, and closes MQ cleanly.

## 4. Telemetry Collector & Store (`internal/store`, `cmd/collector`)
- **Ingestion**:
  - Subscribes to `internal/mq`, unmarshals telemetry records, validates required fields (`gpu_id`/`uuid`, `metric_name`, `timestamp`, `value`), logs and skips malformed records without crashing, and calls `Ack()`.
- **Thread-Safe Storage (`internal/store`)**:
  - Protected by `sync.RWMutex` (or sharded locks) for concurrent writes from Collectors and concurrent reads from the REST API.
  - Indexes entries per GPU identifier (supporting lookup by `uuid` and `gpu_id`) in ascending chronological order by `timestamp`.
  - Supports listing all GPUs with ingested data and querying per-GPU telemetry with inclusive `[start_time, end_time]` bounds.