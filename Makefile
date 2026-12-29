.PHONY: test run bench crash cluster status failover chaos etcd compare

# -race makes Go report two goroutines touching the same data without a lock. It is slow, so the
# 1000 random runs of internal/raft, which has no goroutines, follow without it.
test:
	go vet ./...
	go test -race -short ./...
	go test ./internal/raft

run:
	go run ./cmd/server $(ARGS)

bench:
	go run ./cmd/bench $(ARGS)

# Kills the server while clients write, and checks that no confirmed write is lost.
crash:
	go run ./cmd/crashtest $(ARGS)

# Three servers that keep the same data, on ports 8101 to 8103.
cluster:
	@bash scripts/cluster.sh $(ARGS)

status:
	@bash scripts/status.sh

# Kills the leader again and again, and measures how long until writes work again.
failover:
	go run ./cmd/failover $(ARGS)

# Kills servers and cuts the network while clients work, and checks every answer.
chaos:
	go run ./cmd/chaos $(ARGS)

# Three etcd servers on ports 9101 to 9103. Downloads etcd the first time.
etcd:
	@bash scripts/etcd.sh

# The same work for QuorumKV and etcd, in one table.
compare:
	@bash scripts/compare.sh
