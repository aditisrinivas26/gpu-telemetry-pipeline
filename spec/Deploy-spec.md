# Specification 3: Containerization, Kubernetes Helm Chart & Documentation

## 1. Multi-Stage Dockerfiles (`deployments/docker/`)
- **Files**:
  - `deployments/docker/Dockerfile.streamer`
  - `deployments/docker/Dockerfile.collector`
  - `deployments/docker/Dockerfile.api`
- **Build & Runtime Standards**:
  - Stage 1 (`golang:1.22-alpine`): Copies `go.mod`/`go.sum`, downloads modules, and compiles static binary (`CGO_ENABLED=0 GOOS=linux`).
  - Stage 2 (`alpine:3.19` or `gcr.io/distroless/static-debian12:nonroot`): Copies binary (and sample CSV data for streamer), runs as non-root user, sets `ENTRYPOINT`.
  - `Dockerfile.api` exposes port `8080`.

## 2. Kubernetes Helm Chart (`deployments/helm/gpu-telemetry/`)
- **Chart Structure**:
  - `Chart.yaml`
  - `values.yaml`
  - `templates/configmap.yaml` (CSV data / pipeline configuration)
  - `templates/streamer-deployment.yaml`
  - `templates/collector-deployment.yaml`
  - `templates/api-deployment.yaml`
  - `templates/api-service.yaml`
- **Configurable `values.yaml` Requirements**:
  - Independent replica scaling (`streamer.replicaCount`, `collector.replicaCount`, `api.replicaCount`), supporting scaling Streamers and Collectors up to **10 replicas** each.
  - Configurable image repository, tag, and pullPolicy per component.
  - Configurable queue partition count, buffer size, stream interval, and API port (`8080`).
  - HTTP `livenessProbe` and `readinessProbe` configured on the `api` Deployment.

## 3. Documentation & AI Usage Audit (`README.md` & `PROMPTS_LOG.md`)
- **`README.md` Required Sections**:
  1. **Architecture & Design Trade-offs**: ASCII architecture diagram, custom MQ internals, scaling strategy up to 10 Streamers/Collectors, memory backpressure bounds, and availability/consistency trade-offs.
  2. **Build & Run Instructions**: Prerequisites, `make build`, `make test`, `make openapi`, local execution, `make docker-build`, and `helm install` commands.
  3. **User Workflow & API Examples**: Step-by-step `curl` commands demonstrating GPU discovery (`GET /api/v1/gpus`) and time-bounded telemetry queries (`GET /api/v1/gpus/{id}/telemetry?start_time=...&end_time=...`).
  4. **AI-Assisted Development Workflow**:
     - Exact prompts used across repository setup, implementation, unit tests, and build/deployment setup.
     - Explicit analysis of **where AI outputs fell short** and required manual intervention/fixes.