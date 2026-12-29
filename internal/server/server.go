// Package server puts a key-value store behind HTTP.
//
//	GET    /kv/{key}   200 with the value, or 404
//	PUT    /kv/{key}   204, the request body is the value
//	DELETE /kv/{key}   204, or 404
//	GET    /healthz    200
//
// A 204 means that the change is safe. Other answers of a replicated store:
//
//	307   this server is not the leader; the Location header has the leader's address
//	503   no leader at the moment; nothing was changed, try again
//	504   the leader failed at the wrong moment; the change may or may not be saved
package server

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/addce/quorumkv/internal/replica"
	"github.com/addce/quorumkv/internal/store"
)

const (
	maxValueBytes = 1 << 20 // 1 MB
	timeout       = 3 * time.Second
)

type KV interface {
	Get(ctx context.Context, key string) (value string, ok bool, err error)
	Put(ctx context.Context, key, value string) error
	Delete(ctx context.Context, key string) (existed bool, err error)
}

// Single makes a store without replication fit into this server.
type Single struct{ Store *store.Store }

func (s Single) Get(_ context.Context, key string) (string, bool, error) {
	value, ok := s.Store.Get(key)
	return value, ok, nil
}
func (s Single) Put(_ context.Context, key, value string) error { return s.Store.Put(key, value) }
func (s Single) Delete(_ context.Context, key string) (bool, error) {
	return s.Store.Delete(key)
}

func New(kv KV) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		value, ok, err := kv.Get(ctx, r.PathValue("key"))
		if err != nil {
			failed(w, r, err)
			return
		}
		if !ok {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		io.WriteString(w, value)
	})

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "value is larger than 1 MB", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "cannot read the request body", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := kv.Put(ctx, r.PathValue("key"), string(body)); err != nil {
			failed(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		existed, err := kv.Delete(ctx, r.PathValue("key"))
		if err != nil {
			failed(w, r, err)
			return
		}
		if !existed {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	return mux
}

func failed(w http.ResponseWriter, r *http.Request, err error) {
	var other replica.NotLeader
	switch {
	case errors.As(err, &other):
		http.Redirect(w, r, "http://"+other.Addr+r.URL.EscapedPath(), http.StatusTemporaryRedirect)
	case errors.Is(err, replica.ErrNoLeader):
		http.Error(w, "no leader at the moment, try again", http.StatusServiceUnavailable)
	case errors.Is(err, replica.ErrUnknown):
		http.Error(w, "the leader failed; the change may or may not be saved", http.StatusGatewayTimeout)
	default:
		log.Print(err)
		http.Error(w, "the change was not saved", http.StatusInternalServerError)
	}
}
