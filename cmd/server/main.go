// Command server runs one server.
//
// Alone:
//
//	go run ./cmd/server -addr localhost:8100
//
// As one of three that keep the same data (or use "make cluster"):
//
//	go run ./cmd/server -id 1 -cluster localhost:8101,localhost:8102,localhost:8103 -data data/node1
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/addce/quorumkv/internal/replica"
	"github.com/addce/quorumkv/internal/server"
	"github.com/addce/quorumkv/internal/store"
)

func main() {
	addr := flag.String("addr", "localhost:8100", "address to listen on, for a server alone")
	id := flag.Int("id", 0, "number of this server in -cluster, starting at 1")
	cluster := flag.String("cluster", "", "addresses of all servers, separated by commas, the same list for each of them")
	dir := flag.String("data", "data", "folder for the log and the snapshot; each server needs its own")
	fsync := flag.Bool("fsync", true, "wait for the disk on every write; false is faster but can lose data in a power failure")
	snapshotBytes := flag.Int64("snapshot-bytes", 64<<20, "log size that triggers a snapshot")
	flag.Parse()

	var handler http.Handler
	var closeStore func() error
	stopped, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *cluster == "" {
		kv, err := store.Open(*dir, store.Options{NoFsync: !*fsync, SnapshotBytes: *snapshotBytes})
		if err != nil {
			log.Fatal(err)
		}
		handler, closeStore = server.New(server.Single{Store: kv}), kv.Close
	} else {
		addrs := map[int]string{}
		for i, a := range strings.Split(*cluster, ",") {
			addrs[i+1] = strings.TrimSpace(a)
		}
		r, err := replica.Open(replica.Options{ID: *id, Addrs: addrs, Dir: *dir, NoFsync: !*fsync, SnapshotBytes: *snapshotBytes})
		if err != nil {
			log.Fatal(err)
		}
		*addr = addrs[*id]
		mux := server.New(r)
		mux.Handle("POST "+replica.Path, r)
		mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(r.Status())
		})
		handler, closeStore = mux, r.Close
		go func() {
			<-r.Done()
			if err := r.Err(); err != nil {
				log.Fatalf("node %d stops: %v", *id, err)
			}
		}()
	}

	srv := &http.Server{Addr: *addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	// Ctrl+C: stop taking new requests, finish the running ones, then exit.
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
	if err := closeStore(); err != nil {
		log.Fatal(err)
	}
	log.Print("stopped")
}
