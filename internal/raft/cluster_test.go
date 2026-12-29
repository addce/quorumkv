package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// cluster is a simulated group of nodes with a bad network. One seed always gives the same run.
type cluster struct {
	t        *testing.T
	seed     uint64
	random   *rand.Rand
	nodes    map[int]*Node     // running nodes
	disk     map[int]HardState // what each node saved; survives a crash
	ids      []int
	now      int
	flying   []flight
	dropRate float64
	group    map[int]int    // nodes with different groups cannot talk to each other
	leaders  map[uint64]int // term -> the leader seen in that term
}

type flight struct {
	arrives int
	message Message
}

func newCluster(t *testing.T, size int, seed uint64) *cluster {
	c := &cluster{
		t: t, seed: seed, random: rand.New(rand.NewPCG(seed, 0)),
		nodes: map[int]*Node{}, disk: map[int]HardState{}, group: map[int]int{}, leaders: map[uint64]int{},
	}
	for id := 1; id <= size; id++ {
		c.ids = append(c.ids, id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

func (c *cluster) start(id int) {
	peers := slices.DeleteFunc(slices.Clone(c.ids), func(other int) bool { return other == id })
	c.nodes[id] = New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: c.random.IntN}, c.disk[id])
}

func (c *cluster) crash(id int) { delete(c.nodes, id) }

// run lets time pass: every node ticks, and messages arrive after 1 to 3 ticks, or never.
func (c *cluster) run(ticks int) {
	c.t.Helper()
	for range ticks {
		c.now++
		for _, id := range c.ids {
			if n := c.nodes[id]; n != nil {
				n.Tick()
				c.handle(n)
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

// handle saves and sends what the node wants, and checks the most important rule of Raft.
func (c *cluster) handle(n *Node) {
	c.t.Helper()
	r := n.Ready()
	if r.Save {
		c.disk[n.ID()] = r.State
	}
	for _, m := range r.Messages {
		if c.random.Float64() >= c.dropRate {
			c.flying = append(c.flying, flight{c.now + 1 + c.random.IntN(3), m})
		}
	}
	if n.State() == Leader {
		if other, seen := c.leaders[n.Term()]; seen && other != n.ID() {
			c.t.Fatalf("seed %d, tick %d: nodes %d and %d are both leader in term %d", c.seed, c.now, other, n.ID(), n.Term())
		}
		c.leaders[n.Term()] = n.ID()
	}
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
