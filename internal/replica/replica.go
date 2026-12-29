// Package replica is one server of a replicated key-value store.
//
// It connects the Raft algorithm in internal/raft with a real clock, disk and network.
// All servers run the same changes in the same order, so they all have the same data.
package replica

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"github.com/addce/quorumkv/internal/raft"
	"github.com/addce/quorumkv/internal/store"
)

var (
	ErrClosed = errors.New("replica: closed")
	// ErrUnknown means that the leader lost its place before it could confirm a change.
	// The new leader may have the change or not.
	ErrUnknown = errors.New("replica: the leader changed; the change may or may not be saved")
	// ErrNoLeader means that there is no leader right now. Nothing was changed.
	ErrNoLeader = errors.New("replica: no leader at the moment, try again")
)

// NotLeader says which server to ask instead. Nothing was changed.
type NotLeader struct{ Addr string }

func (e NotLeader) Error() string { return "replica: the leader is " + e.Addr }

type Options struct {
	ID      int
	Addrs   map[int]string // all servers, this one too
	Dir     string
	NoFsync bool
	Tick    time.Duration // 0 means 15 ms: heartbeats every 30 ms, elections after 150 to 285 ms of silence
}

// Status is a short report for people and tests.
type Status struct {
	ID         int    `json:"id"`
	State      string `json:"state"`
	Term       uint64 `json:"term"`
	Leader     int    `json:"leader"`
	LeaderAddr string `json:"leader_addr"`
	Committed  uint64 `json:"committed"`
	Keys       int    `json:"keys"`
}

// request is one waiting caller of Get, Put or Delete.
type request struct {
	command store.Command // for changes
	key     string        // for reads
	term    uint64        // the leader's term when it accepted the request
	round   uint64        // for reads, see raft.RequestRead
	result  chan result
}

type result struct {
	value string
	ok    bool
	err   error
}

type Replica struct {
	options Options
	inbox   chan raft.Message
	changes chan *request
	reads   chan *request
	stop    chan struct{}
	done    chan struct{}
	failure error // why the replica stopped; set before done is closed
	status  atomic.Pointer[Status]

	toDisk chan []raft.Ready // work for the disk goroutine
	saved  chan saved        // its answers

	// Only the run goroutine uses the rest, so nothing here needs a lock.
	node    *raft.Node
	unsaved []raft.Ready // what to save next
	busy    bool         // the disk goroutine is working
	network interface{ send(raft.Message) }
	data    map[string]string
	saving  map[uint64]*request // changes by their index in the log
	reading []*request          // reads that wait for their round
	early   []*request          // reads that came before the leader was ready for them
	ledTerm uint64              // the term in which this node was the leader in the last loop, or 0
}

// saved says that these writes are on the disk, unless err is set.
type saved struct {
	writes []raft.Ready
	err    error
}

// Open loads what the server saved before and joins the others.
func Open(options Options) (*Replica, error) {
	if options.Addrs[options.ID] == "" {
		return nil, fmt.Errorf("replica: node %d is not in the list of servers", options.ID)
	}
	if options.Tick == 0 {
		options.Tick = 15 * time.Millisecond
	}
	if err := os.MkdirAll(options.Dir, 0o755); err != nil {
		return nil, err
	}
	d, state, entries, err := openDisk(options.Dir, !options.NoFsync)
	if err != nil {
		return nil, err
	}
	var peers []int
	for id := range options.Addrs {
		if id != options.ID {
			peers = append(peers, id)
		}
	}
	slices.Sort(peers)
	r := &Replica{
		options: options,
		inbox:   make(chan raft.Message, 1024),
		changes: make(chan *request, 1024),
		reads:   make(chan *request, 1024),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		toDisk:  make(chan []raft.Ready, 1),
		saved:   make(chan saved, 1),
		node: raft.New(raft.Config{
			ID: options.ID, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: rand.IntN,
		}, state, entries),
		data:   map[string]string{},
		saving: map[uint64]*request{},
	}
	r.network = newNetwork(options.ID, options.Addrs, r.stop)
	r.publish()
	log.Printf("node %d: loaded term %d and %d log entries", options.ID, state.Term, len(entries))
	go r.run(d)
	return r, nil
}

// Get returns the value of key. It sees every change that was confirmed before the call.
func (r *Replica) Get(ctx context.Context, key string) (string, bool, error) {
	res := r.ask(ctx, r.reads, &request{key: key})
	if res.err == ErrUnknown {
		res.err = ErrNoLeader // a read changes nothing, so there is nothing unknown
	}
	return res.value, res.ok, res.err
}

// Put stores value under key. When it returns nil, a majority of the servers has the change on disk.
func (r *Replica) Put(ctx context.Context, key, value string) error {
	return r.ask(ctx, r.changes, &request{command: store.Command{Op: store.OpPut, Key: key, Value: value}}).err
}

// Delete removes key. It returns false if the key did not exist.
func (r *Replica) Delete(ctx context.Context, key string) (bool, error) {
	res := r.ask(ctx, r.changes, &request{command: store.Command{Op: store.OpDelete, Key: key}})
	return res.ok, res.err
}

func (r *Replica) ask(ctx context.Context, queue chan<- *request, q *request) result {
	q.result = make(chan result, 1)
	select {
	case queue <- q:
	case <-r.done:
		return result{err: ErrClosed}
	case <-ctx.Done():
		return result{err: ErrNoLeader}
	}
	select {
	case res := <-q.result:
		return res
	case <-r.done:
		return result{err: ErrUnknown}
	case <-ctx.Done():
		return result{err: ErrUnknown}
	}
}

func (r *Replica) Status() Status { return *r.status.Load() }

// Done is closed when the replica stops. Err then says why; it is nil after Close.
func (r *Replica) Done() <-chan struct{} { return r.done }
func (r *Replica) Err() error            { return r.failure }

func (r *Replica) Close() error {
	close(r.stop)
	<-r.done
	return r.failure
}

// run is the only goroutine that touches the node and the data. It never waits for the disk or
// the network, so it can always answer other servers and clients.
func (r *Replica) run(d *disk) {
	diskDone := make(chan struct{})
	go func() {
		r.runDisk(d)
		close(diskDone)
	}()
	defer func() {
		close(r.toDisk)
		<-diskDone
		close(r.done)
	}()
	ticker := time.NewTicker(r.options.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.node.Tick()
		case m := <-r.inbox:
			r.node.Step(m)
		case q := <-r.changes:
			r.startChange(q)
		case q := <-r.reads:
			r.early = append(r.early, q)
		case s := <-r.saved:
			if r.failure = r.finishSave(s); r.failure != nil {
				return // without its disk, a server must not take part any more
			}
		case <-r.stop:
			return
		}
		r.takeWaiting()
		r.startReads()
		if r.failure = r.handle(r.node.Ready()); r.failure != nil {
			return
		}
		r.dropRequestsOfOldTerms()
		r.publish()
	}
}

// takeWaiting takes everything that arrived in the meantime, so that it shares one message.
func (r *Replica) takeWaiting() {
	for range 1024 {
		select {
		case m := <-r.inbox:
			r.node.Step(m)
		case q := <-r.changes:
			r.startChange(q)
		case q := <-r.reads:
			r.early = append(r.early, q)
		default:
			return
		}
	}
}

// handle does what Raft asks for, see raft.Ready.
func (r *Replica) handle(ready raft.Ready) error {
	r.sendAll(ready.Messages)
	if err := r.applyAll(ready.Committed); err != nil {
		return err
	}
	r.answerReads(ready.ReadRound)
	if ready.NeedsDisk() {
		r.unsaved = append(r.unsaved, ready)
	}
	r.startSave()
	return nil
}

// startSave gives the disk its next work, if it has nothing to do. Everything that came up while
// it was busy goes together, with a single flush.
func (r *Replica) startSave() {
	if r.busy || len(r.unsaved) == 0 {
		return
	}
	r.toDisk <- r.unsaved
	r.unsaved, r.busy = nil, true
}

// finishSave does what had to wait for the disk.
func (r *Replica) finishSave(s saved) error {
	if s.err != nil {
		return s.err
	}
	r.busy = false
	for _, ready := range s.writes {
		r.sendAll(ready.AfterSave)
		r.node.Saved(ready)
	}
	return nil
}

// runDisk is the only goroutine that writes to the disk.
func (r *Replica) runDisk(d *disk) {
	defer d.log.Close()
	for writes := range r.toDisk {
		r.saved <- saved{writes, d.save(writes)}
	}
}

func (r *Replica) sendAll(messages []raft.Message) {
	for _, m := range messages {
		r.network.send(m)
	}
}

// applyAll runs committed changes on the data, and answers the clients that wait for them.
func (r *Replica) applyAll(entries []raft.Entry) error {
	for _, e := range entries {
		var res result
		if len(e.Data) > 0 { // a new leader adds an empty entry
			c, err := store.DecodeCommand(e.Data)
			if err != nil {
				return err
			}
			_, res.ok = r.data[c.Key]
			switch c.Op {
			case store.OpPut:
				r.data[c.Key] = c.Value
			case store.OpDelete:
				delete(r.data, c.Key)
			}
		}
		if q := r.saving[e.Index]; q != nil {
			delete(r.saving, e.Index)
			if q.term != e.Term {
				res = result{err: ErrUnknown} // another leader's entry took this place
			}
			q.result <- res
		}
	}
	return nil
}

func (r *Replica) startChange(q *request) {
	index, term, ok := r.node.Propose(q.command.Encode())
	if !ok {
		q.result <- result{err: r.notLeader()}
		return
	}
	q.term = term
	r.saving[index] = q
}

// startReads lets all new reads share one round.
func (r *Replica) startReads() {
	if len(r.early) == 0 {
		return
	}
	if r.node.State() != raft.Leader {
		for _, q := range r.early {
			q.result <- result{err: r.notLeader()}
		}
		r.early = nil
		return
	}
	round, ok := r.node.RequestRead()
	if !ok {
		return // a new leader; it works as soon as its first entry is committed
	}
	for _, q := range r.early {
		q.round, q.term = round, r.node.Term()
	}
	r.reading = append(r.reading, r.early...)
	r.early = nil
}

func (r *Replica) answerReads(round uint64) {
	done := 0
	for done < len(r.reading) && r.reading[done].round <= round && r.reading[done].term == r.node.Term() {
		q := r.reading[done]
		value, ok := r.data[q.key]
		q.result <- result{value: value, ok: ok}
		done++
	}
	r.reading = slices.Delete(r.reading, 0, done)
}

// dropRequestsOfOldTerms answers clients whose leader is not the leader any more.
func (r *Replica) dropRequestsOfOldTerms() {
	leading, term := r.node.State() == raft.Leader, r.node.Term()
	if leading && term == r.ledTerm {
		return
	}
	r.ledTerm = 0
	if leading {
		r.ledTerm = term
	}
	for index, q := range r.saving {
		if !leading || q.term != term {
			delete(r.saving, index)
			q.result <- result{err: ErrUnknown}
		}
	}
	r.reading = slices.DeleteFunc(r.reading, func(q *request) bool {
		if leading && q.term == term {
			return false
		}
		q.result <- result{err: r.notLeader()} // a read changes nothing, so it is safe to try again
		return true
	})
}

func (r *Replica) notLeader() error {
	if leader := r.node.Leader(); leader != raft.None && leader != r.options.ID {
		return NotLeader{r.options.Addrs[leader]}
	}
	return ErrNoLeader
}

func (r *Replica) publish() {
	leader := r.node.Leader()
	r.status.Store(&Status{
		ID: r.options.ID, State: r.node.State().String(), Term: r.node.Term(),
		Leader: leader, LeaderAddr: r.options.Addrs[leader],
		Committed: r.node.Committed(), Keys: len(r.data),
	})
}
