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
	flag.Parse()

	srv := &http.Server{Addr: *addr, Handler: server.New(store.New()), ReadHeaderTimeout: 5 * time.Second}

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
	log.Print("stopped")
}
