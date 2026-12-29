package raft

import "testing"

func newNode(id int, saved HardState, peers ...int) *Node {
	return New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: func(int) int { return 0 }}, saved)
}

func TestMajority(t *testing.T) {
	for nodes, want := range map[int]int{1: 1, 2: 2, 3: 2, 4: 3, 5: 3, 7: 4} {
		if got := newNode(1, HardState{}, make([]int, nodes-1)...).majority(); got != want {
			t.Errorf("majority of %d nodes = %d; want %d", nodes, got, want)
		}
	}
}

func TestSilenceStartsAnElection(t *testing.T) {
	n := newNode(1, HardState{Term: 4, VotedFor: 2}, 2, 3)
	for range 9 {
		n.Tick()
	}
	if n.State() != Follower || n.Term() != 4 {
		t.Fatalf("after 9 ticks: %v in term %d; want follower in term 4", n.State(), n.Term())
	}
	n.Tick()
	if n.State() != Candidate || n.Term() != 5 {
		t.Fatalf("after 10 ticks: %v in term %d; want candidate in term 5", n.State(), n.Term())
	}
	r := n.Ready()
	if want := (HardState{Term: 5, VotedFor: 1}); !r.Save || r.State != want {
		t.Fatalf("saved state %+v (save=%v); want %+v: a candidate votes for itself", r.State, r.Save, want)
	}
	if len(r.Messages) != 2 || r.Messages[0].Type != VoteRequest || r.Messages[0].Term != 5 {
		t.Fatalf("messages %v; want a VoteRequest in term 5 to nodes 2 and 3", r.Messages)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	ask := func(from int, term uint64) bool {
		n.Step(Message{Type: VoteRequest, From: from, To: 1, Term: term})
		return n.Ready().Messages[0].OK
	}
	if !ask(2, 1) {
		t.Fatal("node 2 asked first in term 1 and should get the vote")
	}
	if ask(3, 1) {
		t.Fatal("node 3 also got the vote in term 1: that is two votes in one term")
	}
	if !ask(2, 1) {
		t.Fatal("node 2 asked again, because the first answer was lost, and should hear yes again")
	}
	if !ask(3, 2) {
		t.Fatal("term 2 is a new election, so node 3 should get the vote")
	}
	if ask(2, 1) {
		t.Fatal("a request from the old term 1 got a vote")
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	n.Step(Message{Type: VoteRequest, From: 2, To: 1, Term: 1})
	saved := n.Ready().State

	n = newNode(1, saved, 2, 3) // crash and restart
	n.Step(Message{Type: VoteRequest, From: 3, To: 1, Term: 1})
	if n.Ready().Messages[0].OK {
		t.Fatal("after a restart the node voted a second time in term 1")
	}
}

func TestRepeatedReplyCountsOnce(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3, 4, 5)
	for range 10 {
		n.Tick()
	}
	for range 3 {
		n.Step(Message{Type: VoteReply, From: 2, To: 1, Term: 1, OK: true})
	}
	if n.State() == Leader {
		t.Fatal("node 1 has 2 of 5 votes, but one of them was delivered three times, and it became leader")
	}
	n.Step(Message{Type: VoteReply, From: 3, To: 1, Term: 1, OK: true})
	if n.State() != Leader {
		t.Fatalf("node 1 has 3 of 5 votes and is %v; want leader", n.State())
	}
}

func TestClusterOfOne(t *testing.T) {
	c := newCluster(t, 1, 1)
	c.mustElect(30)
}

func TestLeaderIsElectedAndStays(t *testing.T) {
	for seed := range uint64(100) {
		c := newCluster(t, 3, seed)
		leader, term := c.mustElect(200).ID(), c.leader().Term()
		c.run(500)
		if now := c.leader(); now == nil || now.ID() != leader || now.Term() != term {
			t.Fatalf("seed %d: without any failure, the leader changed from node %d in term %d", seed, leader, term)
		}
	}
}

func TestNewLeaderAfterCrash(t *testing.T) {
	for seed := range uint64(100) {
		c := newCluster(t, 3, seed)
		old := c.mustElect(200).ID()
		c.crash(old)
		if leader := c.mustElect(200); leader.ID() == old {
			t.Fatal("the crashed node is still the leader")
		}
		c.start(old) // it comes back and must accept the new leader
		c.run(50)
		c.mustElect(200)
	}
}

func TestMinorityCannotElect(t *testing.T) {
	for seed := range uint64(100) {
		c := newCluster(t, 5, seed)
		old := c.mustElect(200).ID()
		// Cut off the leader and one follower. The other three can go on; these two must not elect anyone.
		c.group[old], c.group[old%5+1] = 1, 1
		c.run(300)
		leader := c.leader()
		if leader == nil || c.group[leader.ID()] != 0 {
			t.Fatalf("seed %d: the side with 3 of 5 nodes has no leader", seed)
		}
		c.group = map[int]int{} // the network works again, and the old leader must step down
		c.run(50)
		c.mustElect(200)
	}
}

// Random crashes, restarts, network cuts and lost messages. handle checks after every single
// step that no term has two leaders. In the end everything works again, and a leader must appear.
func TestRandomFailures(t *testing.T) {
	runs := 1000
	if testing.Short() {
		runs = 100
	}
	for seed := range uint64(runs) {
		size := 3 + 2*int(seed%3) // 3, 5 or 7 nodes
		c := newCluster(t, size, seed)
		c.dropRate = c.random.Float64() * 0.4
		for range 40 {
			id := 1 + c.random.IntN(size)
			switch c.random.IntN(4) {
			case 0:
				c.crash(id)
			case 1:
				if c.nodes[id] == nil {
					c.start(id)
				}
			case 2:
				c.group[id] = c.random.IntN(2)
			case 3:
				c.group = map[int]int{}
			}
			c.run(1 + c.random.IntN(40))
		}
		c.dropRate, c.group = 0, map[int]int{}
		for _, id := range c.ids {
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.mustElect(1000)
	}
}
