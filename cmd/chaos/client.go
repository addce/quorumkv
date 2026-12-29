package main

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"

	kv "github.com/addce/quorumkv/internal/check"
)

// history records every operation with its start and end.
type history struct {
	mu         sync.Mutex
	started    time.Time
	operations []porcupine.Operation
	unknown    int
}

func (h *history) now() int64 { return int64(time.Since(h.started)) }

func (h *history) add(client int, in kv.Input, call int64, out kv.Output) {
	end := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	if out.Unknown {
		h.unknown++
		end = math.MaxInt64 // it may still happen at any later time
	}
	h.operations = append(h.operations, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: end})
}

var httpClient = &http.Client{
	Timeout:   time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: 100},
	// The address in a redirect is only for the servers. The client tries the next server instead.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// client sends random operations until stop is closed. A client that also writes stays with the
// leader it found. A client that only reads asks a random server each time: it is the one that
// finds a cut-off leader that still answers with old values.
func client(id int, onlyReads bool, addrs []string, h *history, keyNow func() string, stop <-chan struct{}) {
	server := rand.IntN(len(addrs))
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		default:
		}
		in := kv.Input{Key: keyNow()}
		if onlyReads {
			server = rand.IntN(len(addrs))
		}
		switch p := rand.IntN(10); {
		case onlyReads || p < 3:
			in.Kind = kv.Get
		case p < 9:
			in.Kind, in.Value = kv.Put, fmt.Sprintf("c%d-%d", id, n) // every value is used once
		default:
			in.Kind = kv.Delete
		}
		call := h.now()
		out, done := send(addrs[server], in)
		if !done {
			server = (server + 1) % len(addrs)
			time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
			continue // nothing happened, so there is nothing to record
		}
		h.add(id, in, call, out)
		if out.Unknown {
			server = (server + 1) % len(addrs)
		}
	}
}

// send does one operation. done is false if it certainly changed nothing.
func send(addr string, in kv.Input) (out kv.Output, done bool) {
	method := map[kv.Kind]string{kv.Get: "GET", kv.Put: "PUT", kv.Delete: "DELETE"}[in.Kind]
	req, err := http.NewRequest(method, "http://"+addr+"/kv/"+in.Key, strings.NewReader(in.Value))
	check(err)
	resp, err := httpClient.Do(req)
	if err == nil {
		defer resp.Body.Close()
		var body []byte
		if body, err = io.ReadAll(resp.Body); err == nil {
			switch resp.StatusCode {
			case http.StatusOK:
				return kv.Output{Value: string(body)}, true
			case http.StatusNoContent:
				return kv.Output{Existed: true}, true
			case http.StatusNotFound:
				return kv.Output{}, true
			case http.StatusTemporaryRedirect, http.StatusServiceUnavailable:
				return kv.Output{}, false
			}
			err = fmt.Errorf("status %d", resp.StatusCode)
		}
	}
	// A failed read changes nothing. Neither does a write to a server that is not there.
	var dial *net.OpError
	if in.Kind == kv.Get || (errors.As(err, &dial) && dial.Op == "dial") || errors.Is(err, syscall.ECONNREFUSED) {
		return kv.Output{}, false
	}
	return kv.Output{Unknown: true}, true
}
