package replica

import (
	"bytes"
	"encoding/gob"
	"io"
	"net/http"
	"time"

	"github.com/addce/quorumkv/internal/raft"
)

// Path is where the nodes send each other Raft messages.
// Nothing protects it, so the nodes belong in a private network.
const Path = "/raft"

const maxWaiting = 4096 // messages per peer

// network sends messages to the other nodes over HTTP. Losing some is fine: Raft sends again.
//
// A snapshot can be large. It has its own connection, so that heartbeats do not wait behind it.
type network struct {
	queues    map[int]chan raft.Message
	snapshots map[int]chan raft.Message
}

func newNetwork(self int, addrs map[int]string, stop <-chan struct{}) *network {
	n := &network{queues: map[int]chan raft.Message{}, snapshots: map[int]chan raft.Message{}}
	client, slowClient := &http.Client{Timeout: 2 * time.Second}, &http.Client{Timeout: time.Minute}
	for id, addr := range addrs {
		if id != self {
			n.queues[id] = make(chan raft.Message, maxWaiting)
			n.snapshots[id] = make(chan raft.Message) // no queue: while one is on its way, others are dropped
			go deliver(client, "http://"+addr+Path, n.queues[id], stop)
			go deliver(slowClient, "http://"+addr+Path, n.snapshots[id], stop)
		}
	}
	return n
}

// send never waits. If a peer is too slow or down, its messages are dropped.
func (n *network) send(m raft.Message) {
	queue := n.queues[m.To]
	if m.Type == raft.InstallSnapshot {
		queue = n.snapshots[m.To]
	}
	select {
	case queue <- m:
	default:
	}
}

// deliver sends the messages for one peer in order. What arrives during one request goes out
// together in the next one.
func deliver(client *http.Client, url string, queue <-chan raft.Message, stop <-chan struct{}) {
	for {
		var batch []raft.Message
		select {
		case m := <-queue:
			batch = append(batch, m)
		case <-stop:
			return
		}
		for len(queue) > 0 && len(batch) < 64 {
			batch = append(batch, <-queue)
		}
		var body bytes.Buffer
		if err := gob.NewEncoder(&body).Encode(batch); err != nil {
			panic(err) // the types are fixed, so this is a bug
		}
		resp, err := client.Post(url, "application/octet-stream", &body)
		if err != nil {
			continue
		}
		io.Copy(io.Discard, resp.Body) // needed to use the connection again
		resp.Body.Close()
	}
}

// ServeHTTP receives messages from the other nodes.
func (r *Replica) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	var batch []raft.Message
	if err := gob.NewDecoder(req.Body).Decode(&batch); err != nil {
		http.Error(w, "unreadable message", http.StatusBadRequest)
		return
	}
	for _, m := range batch {
		if m.To != r.options.ID || r.options.Addrs[m.From] == "" {
			http.Error(w, "wrong node", http.StatusBadRequest)
			return
		}
		select {
		case r.inbox <- m:
		case <-r.done:
			http.Error(w, "stopped", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
