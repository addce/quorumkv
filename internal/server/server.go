// Package server puts a key-value store behind HTTP.
//
//	GET    /kv/{key}   200 with the value, or 404
//	PUT    /kv/{key}   204, the request body is the value
//	DELETE /kv/{key}   204, or 404
//	GET    /healthz    200
//
// A 204 means that the change is on the disk and survives a crash.
package server

import (
	"errors"
	"io"
	"log"
	"net/http"
)

const maxValueBytes = 1 << 20 // 1 MB

// KV is what the server needs from a store. The replicated store will fit here too.
type KV interface {
	Get(key string) (string, bool)
	Put(key, value string) error
	Delete(key string) (existed bool, err error)
}

func New(kv KV) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, ok := kv.Get(r.PathValue("key"))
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
		if err := kv.Put(r.PathValue("key"), string(body)); err != nil {
			failed(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		existed, err := kv.Delete(r.PathValue("key"))
		if err != nil {
			failed(w, err)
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

func failed(w http.ResponseWriter, err error) {
	log.Print(err)
	http.Error(w, "the change was not saved", http.StatusInternalServerError)
}
