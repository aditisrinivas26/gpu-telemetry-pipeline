MODULE      := gputelemetry
BIN_DIR     := bin
IMAGE_TAG   ?= latest
IMAGE_REPO  ?= gpu-telemetry
OPENAPI_DIR := api
SWAG_VERSION := v1.16.4
GOBIN       := $(shell go env GOPATH)/bin
SWAG        := $(GOBIN)/swag

BINARIES := streamer collector api

.PHONY: all build test bench loadtest openapi docker-build clean

all: build

## build: compile cmd/streamer, cmd/collector and cmd/api into bin/
build:
	@mkdir -p $(BIN_DIR)
	@for bin in $(BINARIES); do \
		echo "==> building $$bin"; \
		go build -o $(BIN_DIR)/$$bin ./cmd/$$bin || exit 1; \
	done

## test: run the full unit test suite with the race detector and print coverage
test:
	go test -race -cover -coverprofile=coverage.out -covermode=atomic ./...
	@echo
	@echo "==> total coverage"
	@go tool cover -func=coverage.out | tail -1

## bench: per-layer micro-benchmarks (mq in-process/RPC single vs batched,
## CSV encode/decode, store puts and WAL fsync single vs group-commit, api
## ingest handler, HTTP writer over loopback). See docs/DESIGN_ANALYSIS.md.
bench:
	go test -run '^$$' -bench . -benchmem ./internal/...

## loadtest: end-to-end pipeline load test (real broker, production
## collector consume loop, real ingest handler) over loopback TCP; pass
## LOADGEN_ARGS, e.g. make loadtest LOADGEN_ARGS="--bytes=2GB" or
## LOADGEN_ARGS="--rate=100000 --duration=30s --wal". See cmd/loadgen.
LOADGEN_ARGS ?= --messages=1000000
loadtest:
	go run ./cmd/loadgen $(LOADGEN_ARGS)

## openapi: regenerate api/swagger.json and api/swagger.yaml from the swag
## annotations on cmd/api's general info block and internal/apiserver's
## handlers (see internal/apiserver/handlers.go). Installs swaggo/swag
## (https://github.com/swaggo/swag) into $GOPATH/bin on first run if it
## isn't already there; it is a codegen tool only, not a module dependency.
openapi: $(SWAG)
	@mkdir -p $(OPENAPI_DIR)
	$(SWAG) init -g cmd/api/main.go --output $(OPENAPI_DIR) --outputTypes json,yaml --parseInternal

$(SWAG):
	@echo "==> installing swag $(SWAG_VERSION) (OpenAPI/Swagger spec generator)"
	go install github.com/swaggo/swag/cmd/swag@$(SWAG_VERSION)

## docker-build: build streamer/collector/api container images
docker-build:
	docker build -f deployments/docker/Dockerfile.streamer  -t $(IMAGE_REPO)-streamer:$(IMAGE_TAG)  .
	docker build -f deployments/docker/Dockerfile.collector -t $(IMAGE_REPO)-collector:$(IMAGE_TAG) .
	docker build -f deployments/docker/Dockerfile.api       -t $(IMAGE_REPO)-api:$(IMAGE_TAG)       .

clean:
	rm -rf $(BIN_DIR) coverage.out
