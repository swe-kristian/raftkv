GO ?= go
BINS := bin/raftkv bin/raftkv-bench bin/chaos

.PHONY: build test race vet fmt fmt-check chaos bench bench-etcd clean

build: $(BINS)

bin/raftkv: cmd/raftkv/*.go internal/*/*.go
	@mkdir -p bin
	$(GO) build -o $@ ./cmd/raftkv

bin/raftkv-bench: cmd/raftkv-bench/*.go internal/*/*.go
	@mkdir -p bin
	$(GO) build -o $@ ./cmd/raftkv-bench

bin/chaos: cmd/chaos/*.go internal/*/*.go
	@mkdir -p bin
	$(GO) build -o $@ ./cmd/chaos

test:
	$(GO) test ./... -count=1

race:
	$(GO) test ./... -race -count=1

vet:
	$(GO) vet ./...

fmt:
	gofmt -w cmd internal

fmt-check:
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; exit 1)

chaos:
	$(GO) run ./cmd/chaos --scenario all --ops 16 --clients 2 --duration 15s

bench:
	DURATION=30s CLIENTS=16 ./scripts/bench.sh

bench-etcd:
	TOTAL=50000 ./scripts/bench-etcd.sh

clean:
	rm -rf bin
