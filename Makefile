.PHONY: help build sim sim-msgs test race determinism chaos linz integration soak bench lint fmt clean

SEEDS  ?= 500
STEPS  ?= 5000
NODES  ?= 5
SEED   ?= 1

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

build: ## Build cerberusd, cerberusctl and cerberussim into ./bin
	go build -o bin/cerberusd ./cmd/cerberusd
	go build -o bin/cerberusctl ./cmd/cerberusctl
	go build -o bin/cerberussim ./cmd/cerberussim

sim: ## Watch a cluster elect, replicate, partition, crash and recover
	go run ./cmd/cerberussim -seed=$(SEED) -nodes=$(NODES)

sim-msgs: ## Same, tracing every message delivery
	go run ./cmd/cerberussim -seed=$(SEED) -nodes=$(NODES) -msgs

test: ## Unit + scenario tests with the race detector
	go test -race ./...

determinism: ## D1-D4: same seed twice must produce identical state hashes
	go test -race -run TestDeterminism -count=1 ./test/harness

chaos: ## Randomized fault injection with invariant checking
	go test -run TestRandomized -count=1 -timeout=2h ./test/chaos -seeds=$(SEEDS) -steps=$(STEPS)

linz: ## Linearizability: Porcupine over randomized fault-injected histories
	go test -count=1 -timeout=2h -run TestLinearizability ./test/linz -seeds=$(SEEDS)

integration: build ## 3 real processes, real gRPC, SIGKILL restarts
	go test -count=1 -tags integration -timeout 20m ./test/integration

soak: ## Long run - 10k seeds x 50k steps of chaos, then 10k linearizability seeds. Slow; nightly.
	go test -run TestRandomized -count=1 -timeout=12h ./test/chaos \
		-seeds=10000 -steps=50000
	go test -run TestLinearizability -count=1 -timeout=12h ./test/linz \
		-seeds=10000 -steps=6000

bench: ## Benchmarks against the PRD section 6 targets (real servers, real fsync)
	go test -run=XXX -bench='WriteThroughput|ReadLatency' -benchtime=20000x ./internal/server
	go test -run=XXX -bench='LeaderFailover|SnapshotRecovery' -benchtime=5x ./internal/server
	go test -run=XXX -bench=. -benchmem ./internal/raft ./internal/store ./internal/storage ./internal/wire

lint: ## go vet + staticcheck
	go vet ./...
	@command -v staticcheck >/dev/null 2>&1 && staticcheck ./... || \
		echo "staticcheck not installed: go install honnef.co/go/tools/cmd/staticcheck@latest"

fmt: ## Format
	gofmt -s -w .

clean: ## Remove build output and node data
	rm -rf bin/ data/ *.test *.out *.pprof
