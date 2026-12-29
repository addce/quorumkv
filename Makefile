.PHONY: test run bench crash

# -race makes Go report two goroutines touching the same data without a lock.
test:
	go vet ./...
	go test -race ./...

run:
	go run ./cmd/server $(ARGS)

bench:
	go run ./cmd/bench $(ARGS)

# Kills the server while clients write, and checks that no confirmed write is lost.
crash:
	go run ./cmd/crashtest $(ARGS)
