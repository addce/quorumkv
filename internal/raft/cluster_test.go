package raft

import (
	"fmt"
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
	group    map[int]int    // nodes with different groups cannot talk to each other
	leaders  map[uint64]int // term -> the leader seen in that term

	committed []Entry     // committed[i] is the entry that the first node applied at index i+1
	applied   map[int]int // how many entries each running node applied since its start
	proposals int
	reads     []read
	readsDone int
}

type read struct {
	node  *Node
	term  uint64
	round uint64
	must  int // how many entries were committed when the read started
}

// disk is slow, and one write waits for the one before it.
type disk struct {
	state   HardState
	entries []Entry
	writes  []write
}

type write struct {
	done  int // tick
	ready Ready
}

// save makes the first count records of r permanent: the state, then one entry after the other.
func (d *disk) save(r Ready, count int) {
	if r.Save && count > 0 {
		d.state = r.State
		count--
	}
	for _, e := range r.Entries[:min(count, len(r.Entries))] {
		if int(e.Index) > len(d.entries)+1 {
			panic(fmt.Sprintf("saves entry %d, but the disk ends at %d", e.Index, len(d.entries)))
		}
		d.entries = append(d.entries[:e.Index-1:e.Index-1], e)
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
	c.applied[id] = 0 // the data in memory is gone; the node applies its log again
	c.nodes[id] = New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: c.random.IntN},
		d.state, slices.Clone(d.entries))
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
	for _, w := range d.writes {
		all := len(w.ready.Entries) + 1
		count := c.random.IntN(all + 1)
		d.save(w.ready, count)
		if count < all {
			break
		}
	}
	d.writes = nil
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
		d.save(r, len(r.Entries)+1)
		c.send(r.AfterSave)
		n.Saved(r)
		c.handle(n)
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
		d.writes = append(d.writes, write{done, r})
	}

	// Rule 1: a term has at most one leader.
	if n.State() == Leader {
		if other, seen := c.leaders[n.Term()]; seen && other != n.ID() {
			c.t.Fatalf("seed %d, tick %d: nodes %d and %d are both leader in term %d", c.seed, c.now, other, n.ID(), n.Term())
		}
		c.leaders[n.Term()] = n.ID()
	}
	// Rule 2: all nodes apply the same entries in the same order. This also holds after a crash.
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
