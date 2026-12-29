// Command server runs one node:  go run ./cmd/server -addr localhost:8100
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/addce/quorumkv/internal/server"
	"github.com/addce/quorumkv/internal/store"
)

func main() {
	addr := flag.String("addr", "localhost:8100", "address to listen on")
	dir := flag.String("data", "data", "folder for the log and the snapshot")
	fsync := flag.Bool("fsync", true, "wait for the disk on every write; false is faster but can lose data in a power failure")
	snapshotBytes := flag.Int64("snapshot-bytes", 64<<20, "log size that triggers a snapshot")
	flag.Parse()

	kv, err := store.Open(*dir, store.Options{NoFsync: !*fsync, SnapshotBytes: *snapshotBytes})
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Addr: *addr, Handler: server.New(kv), ReadHeaderTimeout: 5 * time.Second}

	// Ctrl+C: stop taking new requests, finish the running ones, then exit.
	stopped, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		<-stopped.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		close(done)
	}()

	log.Printf("listening on http://%s", *addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
	if err := kv.Close(); err != nil {
		log.Fatal(err)
	}
	log.Print("stopped")
}
