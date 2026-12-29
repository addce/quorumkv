.PHONY: test run bench

# -race makes Go report two goroutines touching the same data without a lock.
test:
	go vet ./...
	go test -race ./...

run:
	go run ./cmd/server

bench:
	go run ./cmd/bench $(ARGS)
