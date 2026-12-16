# Specification 2: REST API Gateway, OpenAPI & Verification Suite

## 1. REST API Gateway (`cmd/api`)
- **Server & Lifecycle**:
  - Configurable HTTP listen address (`--addr`, default `:8080`), JSON `Content-Type: application/json` responses, request logging, and graceful shutdown on `SIGINT`/`SIGTERM`.
- **Endpoint 1: List All GPUs**
  - **Route**: `GET /api/v1/gpus`
  - **Behavior**: Returns all distinct GPUs that have available telemetry data, sorted deterministically.
  - **Response Schema (`200 OK`)**:
    ```json
    [
      {
        "id": "GPU-5fd4f087-86f3-7a43-b711-4771313afc50",
        "gpu_id": "0",
        "device": "nvidia0",
        "uuid": "GPU-5fd4f087-86f3-7a43-b711-4771313afc50",
        "model_name": "NVIDIA H100 80GB HBM3",
        "hostname": "mtv5-dgx1-hgpu-031"
      }
    ]
    ```
  - **Empty State**: Returns `200 OK` with `[]` (never `null`).
- **Endpoint 2: Query Telemetry by GPU**
  - **Route**: `GET /api/v1/gpus/{id}/telemetry`
  - **Path Parameter**: `{id}` matches GPU `uuid` (and optionally `gpu_id`).
  - **Query Parameters (Optional)**:
    - `start_time`: RFC3339 timestamp string (e.g., `2026-12-16T10:00:00Z`). Inclusive lower bound (`entry.Timestamp >= start_time`).
    - `end_time`: RFC3339 timestamp string (e.g., `2026-12-16T10:05:00Z`). Inclusive upper bound (`entry.Timestamp <= end_time`).
  - **Ordering**: Ascending chronological order by `timestamp`.
  - **Status Codes**:
    - `200 OK`: JSON array of matching telemetry entries (`[]` if GPU exists/has data outside window).
    - `400 Bad Request`: Malformed `start_time` or `end_time`, or `start_time > end_time`. Returns `{"error": "<message>"}`.
    - `404 Not Found`: Unknown GPU `{id}`. Returns `{"error": "gpu not found"}`.

## 2. Auto-Generated OpenAPI Contract
- **Requirement**: Handler functions carry declarative OpenAPI/Swagger annotations (e.g., `swaggo/swag`).
- **Automation**: Running `make openapi` regenerates `api/swagger.json` and `api/swagger.yaml` directly from code annotations without manual spec editing.

## 3. Unit Test & Coverage Matrix (`*_test.go`)
- **Execution**: `make test` runs `go test -race -cover ./...` cleanly with zero race warnings.
- **Required Test Coverage**:
  - `internal/telemetry`:
    - Continuous loop wraps around EOF seamlessly.
    - Only `timestamp` changes to current UTC time; all other 11 fields remain identical.
    - Sharding across `N` instances partitions rows deterministically.
  - `internal/mq`:
    - Multi-producer (up to 10) and multi-consumer (up to 10) concurrent delivery.
    - Backpressure blocks when buffer is full and respects context timeout/cancellation.
    - `Publish` after `Close()` returns an error; `Close()` leaves zero leaked goroutines.
  - `internal/store`:
    - Chronological ordering of stored telemetry.
    - Exact inclusive boundary matching (`timestamp == start_time` and `timestamp == end_time`).
    - Concurrent read/write safety under `-race`.
  - `cmd/api`:
    - `200 OK` responses for `/api/v1/gpus` and `/api/v1/gpus/{id}/telemetry`.
    - `400 Bad Request` on invalid timestamps or `start_time > end_time`.
    - `404 Not Found` on unknown GPU ID.