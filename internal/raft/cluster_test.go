package raft

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"testing"
)

// cluster is a simulated group of nodes with a bad network. One seed always gives the same run.
type cluster struct {
	t        *testing.T
	seed     uint64
	random   *rand.Rand
	nodes    map[int]*Node // running nodes
	disk     map[int]*disk // what each node saved; survives a crash
	ids      []int
	now      int
	flying   []flight
	dropRate float64
	slowest  int            // a write to a disk takes up to this many ticks
	compact  int            // a node starts a snapshot when it applied this many entries since the last; 0 means never
	group    map[int]int    // nodes with different groups cannot talk to each other
	leaders  map[uint64]int // term -> the leader seen in that term

	committed []Entry     // committed[i] is the entry that the first node applied at index i+1
	applied   map[int]int // how many entries each running node applied since its start
	proposals int
	reads     []read
	readsDone int
	installed int // snapshots that a follower got from its leader
}

type read struct {
	node  *Node
	term  uint64
	round uint64
	must  int // how many entries were committed when the read started
}

// disk is slow, and one write waits for the one before it. But a snapshot of the node's own data
// is written at the same time, because in the real server another goroutine does it.
type disk struct {
	Disk
	writes   []write
	snapshot *write
}

type write struct {
	done     int // tick
	ready    Ready
	snapshot Snapshot
}

// steps returns what the write does, in order. A crash can come between any two steps.
func (d *disk) steps(r Ready) []func() {
	var steps []func()
	if r.Snapshot != nil {
		steps = append(steps, func() { d.saveSnapshot(*r.Snapshot) })
	}
	if r.Rewrite { // a new file gets its name only when it is complete
		return append(steps, func() { d.State, d.Start, d.Entries = r.State, r.Start, slices.Clone(r.Entries) })
	}
	if r.Save {
		steps = append(steps, func() { d.State = r.State })
	}
	for _, e := range r.Entries {
		steps = append(steps, func() {
			before := e.Index - d.Start.Index - 1
			if before > uint64(len(d.Entries)) {
				panic(fmt.Sprintf("saves entry %d, but the disk has %d entries after %d", e.Index, len(d.Entries), d.Start.Index))
			}
			d.Entries = append(d.Entries[:before:before], e)
		})
	}
	return steps
}

func (d *disk) saveSnapshot(s Snapshot) {
	if s.Index > d.Snapshot.Index {
		d.Snapshot = s
	}
}

type flight struct {
	arrives int
	message Message
}

func newCluster(t *testing.T, size int, seed uint64) *cluster {
	c := &cluster{
		t: t, seed: seed, random: rand.New(rand.NewPCG(seed, 0)),
		nodes: map[int]*Node{}, disk: map[int]*disk{}, group: map[int]int{}, leaders: map[uint64]int{},
		applied: map[int]int{}, slowest: 3,
	}
	for id := 1; id <= size; id++ {
		c.ids = append(c.ids, id)
		c.disk[id] = &disk{}
	}
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

func (c *cluster) start(id int) {
	peers := slices.DeleteFunc(slices.Clone(c.ids), func(other int) bool { return other == id })
	d := c.disk[id]
	// The data in memory is gone. The node starts with its snapshot and applies the rest of its log.
	c.load(id, d.Snapshot)
	c.nodes[id] = New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: c.random.IntN},
		Disk{d.State, d.Snapshot, d.Start, slices.Clone(d.Entries)})
}

// data stands for the data after the first count committed entries.
func (c *cluster) data(count int) []byte {
	hash := fnv.New64()
	for _, e := range c.committed[:count] {
		fmt.Fprint(hash, e.Index, e.Term, string(e.Data), ";")
	}
	return hash.Sum(nil)
}

// load replaces the data of a node with a snapshot.
func (c *cluster) load(id int, s Snapshot) {
	c.t.Helper()
	if s.Index > 0 && !bytes.Equal(s.Data, c.data(int(s.Index))) {
		c.t.Fatalf("seed %d, tick %d: node %d gets a snapshot with wrong data for entry %d", c.seed, c.now, id, s.Index)
	}
	c.applied[id] = int(s.Index)
}

// propose sends a new change to every node that thinks it is the leader.
func (c *cluster) propose() {
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil && n.State() == Leader {
			c.proposals++
			n.Propose([]byte(fmt.Sprint("change ", c.proposals)))
			c.handle(n)
		}
	}
}

// crash stops a node. What it was writing is lost, or done, or done in part.
func (c *cluster) crash(id int) {
	delete(c.nodes, id)
	d := c.disk[id]
	if d.snapshot != nil && c.random.IntN(2) == 0 {
		d.saveSnapshot(d.snapshot.snapshot)
	}
	for _, w := range d.writes {
		steps := d.steps(w.ready)
		count := c.random.IntN(len(steps) + 1)
		for _, step := range steps[:count] {
			step()
		}
		if count < len(steps) {
			break
		}
	}
	d.writes, d.snapshot = nil, nil
}

// run lets time pass: every node ticks, and messages arrive after 1 to 3 ticks, or never.
func (c *cluster) run(ticks int) {
	c.t.Helper()
	for range ticks {
		c.now++
		for _, id := range c.ids {
			if n := c.nodes[id]; n != nil {
				n.Tick()
				c.handle(n)
				c.finishWrites(n)
			}
		}
		arrived := []Message{}
		c.flying = slices.DeleteFunc(c.flying, func(f flight) bool {
			if f.arrives <= c.now {
				arrived = append(arrived, f.message)
				return true
			}
			return false
		})
		c.random.Shuffle(len(arrived), func(i, j int) { arrived[i], arrived[j] = arrived[j], arrived[i] })
		for _, m := range arrived {
			if n := c.nodes[m.To]; n != nil && c.group[m.From] == c.group[m.To] {
				n.Step(m)
				c.handle(n)
			}
		}
	}
}

func (c *cluster) finishWrites(n *Node) {
	c.t.Helper()
	d := c.disk[n.ID()]
	for len(d.writes) > 0 && d.writes[0].done <= c.now {
		r := d.writes[0].ready
		d.writes = d.writes[1:]
		for _, step := range d.steps(r) {
			step()
		}
		c.send(r.AfterSave)
		n.Saved(r)
		c.handle(n)
	}
	if d.snapshot != nil && d.snapshot.done <= c.now {
		s := d.snapshot.snapshot
		d.snapshot = nil
		d.saveSnapshot(s)
		n.Compact(s)
		c.handle(n)
	}
}

// startSnapshot starts to write a snapshot when the log has become long enough.
func (c *cluster) startSnapshot(n *Node) {
	d, applied := c.disk[n.ID()], c.applied[n.ID()]
	if c.compact == 0 || d.snapshot != nil || applied < int(n.log[0].Index)+c.compact {
		return
	}
	d.snapshot = &write{
		done:     c.now + c.random.IntN(3*c.slowest+1),
		snapshot: Snapshot{Index: uint64(applied), Term: c.committed[applied-1].Term, Data: c.data(applied)},
	}
}

func (c *cluster) send(messages []Message) {
	for _, m := range messages {
		if c.random.Float64() >= c.dropRate {
			c.flying = append(c.flying, flight{c.now + 1 + c.random.IntN(3), m})
		}
	}
}

// read starts a read on every node that thinks it is the leader.
func (c *cluster) read() {
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil {
			if round, ok := n.RequestRead(); ok {
				c.reads = append(c.reads, read{n, n.Term(), round, len(c.committed)})
				c.handle(n)
			}
		}
	}
}

// handle does what the node wants, and checks the three most important rules.
func (c *cluster) handle(n *Node) {
	c.t.Helper()
	r := n.Ready()
	c.send(r.Messages)
	if r.NeedsDisk() {
		d := c.disk[n.ID()]
		done := c.now + c.random.IntN(c.slowest+1)
		if len(d.writes) > 0 {
			done = max(done, d.writes[len(d.writes)-1].done)
		}
		d.writes = append(d.writes, write{done: done, ready: r})
	}

	// Rule 1: a term has at most one leader.
	if n.State() == Leader {
		if other, seen := c.leaders[n.Term()]; seen && other != n.ID() {
			c.t.Fatalf("seed %d, tick %d: nodes %d and %d are both leader in term %d", c.seed, c.now, other, n.ID(), n.Term())
		}
		c.leaders[n.Term()] = n.ID()
	}
	// Rule 2: all nodes apply the same entries in the same order. This also holds after a crash, and
	// after a snapshot that stands for many entries.
	if r.Snapshot != nil {
		if int(r.Snapshot.Index) <= c.applied[n.ID()] {
			c.t.Fatalf("seed %d, tick %d: node %d goes back from entry %d to %d", c.seed, c.now, n.ID(), c.applied[n.ID()], r.Snapshot.Index)
		}
		c.load(n.ID(), *r.Snapshot)
		c.installed++
	}
	for _, e := range r.Committed {
		i := c.applied[n.ID()]
		c.applied[n.ID()]++
		if int(e.Index) != i+1 {
			c.t.Fatalf("seed %d, tick %d: node %d applies entry %d after entry %d", c.seed, c.now, n.ID(), e.Index, i)
		}
		if i == len(c.committed) {
			c.committed = append(c.committed, e)
		} else if first := c.committed[i]; first.Term != e.Term || string(first.Data) != string(e.Data) {
			c.t.Fatalf("seed %d, tick %d: at index %d node %d applies %q (term %d), but another node applied %q (term %d)",
				c.seed, c.now, e.Index, n.ID(), e.Data, e.Term, first.Data, first.Term)
		}
	}
	c.startSnapshot(n)
	// Rule 3: a read sees every write that was committed anywhere before the read started.
	c.reads = slices.DeleteFunc(c.reads, func(q read) bool {
		if q.node != n || q.term != n.Term() || r.ReadRound < q.round {
			return q.node == n && q.term != n.Term() // the leader changed; the client has to ask again
		}
		if c.applied[n.ID()] < q.must {
			c.t.Fatalf("seed %d, tick %d: a read on node %d sees %d entries, but %d were committed before it",
				c.seed, c.now, n.ID(), c.applied[n.ID()], q.must)
		}
		c.readsDone++
		return true
	})
}

// leader returns the leader that all running nodes of its group agree on, or nil.
func (c *cluster) leader() *Node {
	var leader *Node
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil && n.State() == Leader && (leader == nil || n.Term() > leader.Term()) {
			leader = n
		}
	}
	if leader == nil {
		return nil
	}
	for _, id := range c.ids {
		n := c.nodes[id]
		if n != nil && c.group[id] == c.group[leader.ID()] && (n.Leader() != leader.ID() || n.Term() != leader.Term()) {
			return nil
		}
	}
	return leader
}

func (c *cluster) mustElect(ticks int) *Node {
	c.t.Helper()
	for range ticks {
		c.run(1)
		if leader := c.leader(); leader != nil {
			return leader
		}
	}
	c.t.Fatalf("seed %d: no leader after %d ticks", c.seed, ticks)
	return nil
}

// mustAgree checks that a new change reaches every running node.
func (c *cluster) mustAgree(ticks int) {
	c.t.Helper()
	c.mustElect(ticks)
	before := len(c.committed)
	c.propose()
	for range ticks {
		c.run(1)
		done := len(c.committed) > before
		for id := range c.nodes {
			done = done && c.applied[id] == len(c.committed)
		}
		if done {
			return
		}
	}
	c.t.Fatalf("seed %d: after %d ticks the nodes applied %v of %d entries", c.seed, ticks, c.applied, len(c.committed))
}
