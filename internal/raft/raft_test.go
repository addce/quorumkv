package raft

import (
	"slices"
	"testing"
)

func newNodeWithDisk(id int, disk Disk, peers ...int) *Node {
	return New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, Rand: func(int) int { return 0 }}, disk)
}

func newNode(id int, saved HardState, peers ...int) *Node {
	return newNodeWithDisk(id, Disk{State: saved}, peers...)
}

// newNodeWithLog starts a node whose log has one entry for each of the given terms.
func newNodeWithLog(id int, term uint64, entryTerms []uint64, peers ...int) *Node {
	return newNodeWithDisk(id, Disk{State: HardState{Term: term}, Entries: logOf(entryTerms...)}, peers...)
}

// settle does what the node wants, with a disk that is done at once. It returns the last state
// that was saved, if any, and all messages.
func settle(n *Node) (state HardState, saved bool, messages []Message) {
	for {
		r := n.Ready()
		messages = append(append(messages, r.Messages...), r.AfterSave...)
		if !r.NeedsDisk() {
			return state, saved, messages
		}
		if r.Save {
			state, saved = r.State, true
		}
		n.Saved(r)
	}
}

func logOf(terms ...uint64) []Entry {
	var entries []Entry
	for i, term := range terms {
		entries = append(entries, Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(term)}})
	}
	return entries
}

func termsOf(n *Node) []uint64 {
	var terms []uint64
	for _, e := range n.log[1:] {
		terms = append(terms, e.Term)
	}
	return terms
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
	state, saved, messages := settle(n)
	if want := (HardState{Term: 5, VotedFor: 1}); !saved || state != want {
		t.Fatalf("saved state %+v (save=%v); want %+v: a candidate votes for itself", state, saved, want)
	}
	if len(messages) != 2 || messages[0].Type != VoteRequest || messages[0].Term != 5 {
		t.Fatalf("messages %v; want a VoteRequest in term 5 to nodes 2 and 3", messages)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	ask := func(from int, term uint64) bool {
		n.Step(Message{Type: VoteRequest, From: from, To: 1, Term: term})
		_, _, messages := settle(n)
		return messages[0].OK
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
	saved, _, _ := settle(n)

	n = newNode(1, saved, 2, 3) // crash and restart
	n.Step(Message{Type: VoteRequest, From: 3, To: 1, Term: 1})
	if _, _, messages := settle(n); messages[0].OK {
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
// step that no term has two leaders, that all nodes apply the same changes in the same order, and
// that no read misses an earlier write.
// In the end everything works again, and a new change must reach every node.
func TestRandomFailures(t *testing.T) {
	runs := 1000
	if testing.Short() {
		runs = 100
	}
	for seed := range uint64(runs) {
		size := 3 + 2*int(seed%3) // 3, 5 or 7 nodes
		c := newCluster(t, size, seed)
		c.dropRate = c.random.Float64() * 0.4
		c.slowest = c.random.IntN(20)
		c.compact = c.random.IntN(2) * (1 + c.random.IntN(20))
		for range 40 {
			id := 1 + c.random.IntN(size)
			switch c.random.IntN(5) {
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
			case 4: // the power fails for a moment, so only what is on the disks survives
				for _, id := range c.ids {
					if c.nodes[id] != nil {
						c.crash(id)
						c.start(id)
					}
				}
			}
			for range c.random.IntN(8) {
				c.propose()
				c.run(1 + c.random.IntN(4))
				c.read()
				c.run(1 + c.random.IntN(4))
			}
		}
		c.dropRate, c.slowest, c.group = 0, 3, map[int]int{}
		for _, id := range c.ids {
			if c.nodes[id] == nil {
				c.start(id)
			}
		}
		c.mustAgree(1000)
	}
}

func TestVoteNeedsAGoodLog(t *testing.T) {
	for _, test := range []struct {
		name                string
		lastIndex, lastTerm uint64
		want                bool
	}{
		{"same log", 3, 2, true},
		{"longer log, same last term", 4, 2, true},
		{"shorter log, same last term", 2, 2, false},
		{"shorter log, but a later last term", 1, 3, true},
		{"longer log, but an earlier last term", 9, 1, false},
	} {
		n := newNodeWithLog(1, 5, []uint64{1, 1, 2}, 2, 3)
		n.Step(Message{Type: VoteRequest, From: 2, To: 1, Term: 6, LastIndex: test.lastIndex, LastTerm: test.lastTerm})
		if _, _, messages := settle(n); messages[0].OK != test.want {
			t.Errorf("%s: vote = %v; want %v", test.name, messages[0].OK, test.want)
		}
	}
}

func TestFollowerChecksThePreviousEntry(t *testing.T) {
	for _, test := range []struct {
		name                string
		prevIndex, prevTerm uint64
		entries             []uint64 // terms
		ok                  bool
		want                []uint64 // terms in the log afterwards
	}{
		{"next entry", 3, 2, []uint64{3}, true, []uint64{1, 1, 2, 3}},
		{"heartbeat", 3, 2, nil, true, []uint64{1, 1, 2}},
		{"entry is missing", 4, 2, []uint64{3}, false, []uint64{1, 1, 2}},
		{"entry has another term", 3, 3, []uint64{3}, false, []uint64{1, 1, 2}},
		{"wrong end is replaced", 2, 1, []uint64{3, 3}, true, []uint64{1, 1, 3, 3}},
		{"old message does not cut the log", 0, 0, []uint64{1}, true, []uint64{1, 1, 2}},
	} {
		n := newNodeWithLog(1, 3, []uint64{1, 1, 2}, 2, 3)
		m := Message{Type: Append, From: 2, To: 1, Term: 3, PrevIndex: test.prevIndex, PrevTerm: test.prevTerm}
		for i, term := range test.entries {
			m.Entries = append(m.Entries, Entry{Index: test.prevIndex + uint64(i) + 1, Term: term})
		}
		n.Step(m)
		_, _, messages := settle(n)
		reply := messages[len(messages)-1] // the one after everything is on the disk
		if reply.OK != test.ok || !slices.Equal(termsOf(n), test.want) {
			t.Errorf("%s: ok=%v, log %v; want ok=%v, log %v", test.name, reply.OK, termsOf(n), test.ok, test.want)
		}
		if last := test.prevIndex + uint64(len(test.entries)); reply.OK && reply.Match != last {
			t.Errorf("%s: match %d; want %d", test.name, reply.Match, last)
		}
	}
}

// Figure 8 of the paper: an entry of an older term is on a majority, but it is not safe yet.
func TestOldEntryIsNotCommittedByCounting(t *testing.T) {
	n := newNodeWithLog(1, 3, []uint64{1, 2}, 2, 3, 4, 5)
	for range 10 {
		n.Tick()
	}
	for _, from := range []int{2, 3} {
		n.Step(Message{Type: VoteReply, From: from, To: 1, Term: 4, OK: true})
	}
	settle(n)
	if n.State() != Leader || !slices.Equal(termsOf(n), []uint64{1, 2, 4}) {
		t.Fatalf("%v with log %v; want leader with an empty entry of term 4 at the end", n.State(), termsOf(n))
	}
	for _, from := range []int{2, 3} {
		n.Step(Message{Type: AppendReply, From: from, To: 1, Term: 4, OK: true, Match: 2})
	}
	if n.committed != 0 {
		t.Fatalf("committed = %d; entry 2 is on 3 of 5 nodes, but it is from term 2 and this is term 4", n.committed)
	}
	n.Step(Message{Type: AppendReply, From: 2, To: 1, Term: 4, OK: true, Match: 3})
	if n.committed != 0 {
		t.Fatalf("committed = %d; entry 3 is only on 2 of 5 nodes", n.committed)
	}
	n.Step(Message{Type: AppendReply, From: 3, To: 1, Term: 4, OK: true, Match: 3})
	if n.committed != 3 {
		t.Fatalf("committed = %d; entry 3 is from this term and on 3 of 5 nodes; want 3", n.committed)
	}
}

func TestOnlyTheLeaderAcceptsChanges(t *testing.T) {
	c := newCluster(t, 3, 1)
	leader := c.mustElect(200)
	for _, id := range c.ids {
		if _, _, ok := c.nodes[id].Propose([]byte("x")); ok != (id == leader.ID()) {
			t.Errorf("node %d (%v): Propose ok=%v", id, c.nodes[id].State(), ok)
		}
	}
}

func TestManyProposalsTravelTogether(t *testing.T) {
	c := newCluster(t, 3, 1)
	leader := c.mustElect(200)
	for range 100 {
		leader.Propose([]byte("x"))
	}
	r := leader.Ready()
	if len(r.Messages) != 2 || len(r.Messages[0].Entries) != 100 {
		t.Fatalf("%d messages; want one with 100 entries for each follower", len(r.Messages))
	}
}

func TestFollowerCatchesUpAfterALongTime(t *testing.T) {
	runs := 20
	if testing.Short() {
		runs = 2
	}
	for seed := range uint64(runs) {
		c := newCluster(t, 3, seed)
		c.mustAgree(200) // stop here if copying does not work at all
		late := c.mustElect(200).ID()%3 + 1
		c.crash(late)
		for range 1500 { // more than fits in one message
			c.propose()
		}
		c.run(100)
		c.start(late)
		c.mustAgree(200)
	}
}

// The leader has committed 3 entries, but it only checked that entries 1 and 2 are the same here.
func TestCommitStopsAtTheCheckedPart(t *testing.T) {
	n := newNodeWithLog(1, 3, []uint64{1, 1, 2}, 2, 3)
	n.Step(Message{Type: Append, From: 2, To: 1, Term: 3, PrevIndex: 2, PrevTerm: 1, Commit: 3})
	if n.committed != 2 {
		t.Fatalf("committed = %d; want 2, because entry 3 may still be wrong", n.committed)
	}
}

// Messages share memory with the log. Replacing log entries must not change a message on its way.
func TestSentEntriesNeverChange(t *testing.T) {
	n := newNodeWithLog(1, 0, nil, 2, 3)
	for range 10 {
		n.Tick()
	}
	settle(n) // the vote for itself is on the disk
	n.Step(Message{Type: VoteReply, From: 2, To: 1, Term: 1, OK: true})
	n.Propose([]byte("a"))
	n.Propose([]byte("b"))
	var sent Message
	for _, m := range n.Ready().Messages {
		if len(m.Entries) > 0 {
			sent = m
		}
	}
	before := slices.Clone(sent.Entries)
	n.Step(Message{Type: Append, From: 3, To: 1, Term: 2, Entries: logOf(2, 2, 2)})
	if len(before) != 3 || !slices.Equal(termsOf(n), []uint64{2, 2, 2}) {
		t.Fatalf("sent %v, log %v", before, termsOf(n))
	}
	for i, e := range sent.Entries {
		if e.Term != before[i].Term || string(e.Data) != string(before[i].Data) {
			t.Fatalf("a message that was already sent changed from %v to %v", before, sent.Entries)
		}
	}
}

func TestReadNeedsAMajority(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.mustAgree(200)
	old := c.leader()
	c.read()
	c.run(10)
	if c.readsDone != 1 {
		t.Fatalf("%d reads done; want 1", c.readsDone)
	}

	// Cut off the leader. It does not notice, but its reads must not succeed any more.
	c.group[old.ID()] = 1
	c.read()
	c.run(300)
	if old.State() != Leader || c.readsDone != 1 {
		t.Fatalf("the old leader is %v and %d reads are done; want leader and still 1", old.State(), c.readsDone)
	}
}

func TestLargeEntriesTravelInSeveralMessages(t *testing.T) {
	c := newCluster(t, 3, 1)
	leader := c.mustElect(200)
	for range 10 {
		leader.Propose(make([]byte, maxBytes/2))
	}
	if entries := len(leader.Ready().Messages[0].Entries); entries != 2 {
		t.Fatalf("%d entries of half the limit in one message; want 2", entries)
	}
}

// A vote that is not on the disk yet must not leave the node. After a crash it would vote again.
func TestVoteWaitsForTheDisk(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	n.Step(Message{Type: VoteRequest, From: 2, To: 1, Term: 1})
	first := n.Ready()
	if len(first.Messages) != 0 || len(first.AfterSave) != 1 {
		t.Fatalf("send now: %v, after the save: %v; the vote has to wait", first.Messages, first.AfterSave)
	}
	n.Step(Message{Type: VoteRequest, From: 3, To: 1, Term: 1})
	if second := n.Ready(); len(second.Messages) != 0 {
		t.Fatalf("sent %v while term 1 is still not on the disk", second.Messages)
	}
	n.Saved(first)
	n.Step(Message{Type: VoteRequest, From: 3, To: 1, Term: 1})
	if third := n.Ready(); len(third.Messages) != 1 {
		t.Fatalf("send now: %v; term 1 is on the disk, so nothing has to wait", third.Messages)
	}
}

// A follower with a slow disk says at once "you are my leader", so that reads can go on. But it
// confirms new entries only when they are on its disk.
func TestReadsDoNotWaitForTheDisk(t *testing.T) {
	n := newNodeWithLog(1, 3, []uint64{1, 1, 2}, 2, 3)
	n.Step(Message{Type: Append, From: 2, To: 1, Term: 3, Round: 7, PrevIndex: 3, PrevTerm: 2, Entries: []Entry{{Index: 4, Term: 3}}})
	r := n.Ready()
	if len(r.Messages) != 1 || r.Messages[0].Round != 7 {
		t.Fatalf("messages %v; want an answer to round 7 at once", r.Messages)
	}
	if match := r.Messages[0].Match; match != 3 {
		t.Fatalf("match = %d; want 3, because entry 4 is not on the disk yet", match)
	}
	n.Saved(r)
	if r = n.Ready(); len(r.Messages) != 1 || r.Messages[0].Match != 4 {
		t.Fatalf("messages %v; want match 4, now that entry 4 is on the disk", r.Messages)
	}
}

// The leader's own copy counts like any other: only when it is on the disk.
func TestLeaderCountsItselfOnlyAfterTheSave(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3, 4, 5)
	for range 10 {
		n.Tick()
	}
	settle(n)
	for _, from := range []int{2, 3} {
		n.Step(Message{Type: VoteReply, From: from, To: 1, Term: 1, OK: true})
	}
	r := n.Ready() // the leader's first entry; its disk is slow
	n.Step(Message{Type: AppendReply, From: 2, To: 1, Term: 1, OK: true, Match: 1})
	n.Step(Message{Type: AppendReply, From: 3, To: 1, Term: 1, OK: true, Match: 1})
	if n.committed != 0 {
		t.Fatal("entry 1 is only on the disks of nodes 2 and 3, that is 2 of 5, but it is committed")
	}
	n.Saved(r)
	if n.committed != 1 {
		t.Fatal("entry 1 is on 3 of 5 disks, but it is not committed")
	}
}

// Entry 1 changes from a to b and back to a while the disk is slow. When the first a is saved,
// it must not count: the disk is about to replace it with b.
func TestSaveOfAReplacedEntryDoesNotCount(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	a, b := Entry{Index: 1, Term: 1}, Entry{Index: 1, Term: 2}
	var writes []Ready
	for i, e := range []Entry{a, b, a} {
		n.Step(Message{Type: Append, From: 2 + i%2, To: 1, Term: uint64(i + 1), Entries: []Entry{e}})
		writes = append(writes, n.Ready())
	}
	for i, want := range []uint64{0, 0, 1} {
		n.Saved(writes[i])
		if n.onDisk != want {
			t.Fatalf("after write %d of 3, entries up to %d count as saved; want %d", i+1, n.onDisk, want)
		}
	}
}

// The disk has 3 entries, but entry 3 is wrong, and its replacement is not on the disk yet.
func TestReplacedEntryIsNotOnTheDisk(t *testing.T) {
	n := newNodeWithLog(1, 3, []uint64{1, 1, 2}, 2, 3)
	n.Step(Message{Type: Append, From: 2, To: 1, Term: 3, PrevIndex: 2, PrevTerm: 1, Entries: []Entry{{Index: 3, Term: 3}}})
	if match := n.Ready().Messages[0].Match; match != 2 {
		t.Fatalf("match = %d; want 2", match)
	}
}

// A node that was away gets a snapshot, because the leader has dropped the entries it needs.
func TestLateNodeGetsASnapshot(t *testing.T) {
	for seed := range uint64(100) {
		c := newCluster(t, 3, seed)
		c.compact = 10
		c.mustAgree(200)
		late := c.mustElect(200).ID()%3 + 1
		c.crash(late)
		for range 100 {
			c.propose()
			c.run(1)
		}
		c.run(50)
		if start := c.leader().log[0].Index; start < 50 {
			t.Fatalf("seed %d: after 100 changes the leader's log still starts after entry %d", seed, start)
		}
		c.start(late)
		c.mustAgree(300)
		if c.installed == 0 {
			t.Fatalf("seed %d: the late node has all changes, but it never got a snapshot", seed)
		}
	}
}

// The leader sends the snapshot once and then waits. It must not send it again with every
// heartbeat, because it can be large.
func TestSnapshotIsSentOnce(t *testing.T) {
	n := newNodeWithDisk(1, Disk{
		State:    HardState{Term: 1},
		Snapshot: Snapshot{Index: 5, Term: 1},
		Start:    Entry{Index: 5, Term: 1},
	}, 2, 3)
	for range 10 {
		n.Tick()
	}
	settle(n)
	n.Step(Message{Type: VoteReply, From: 2, To: 1, Term: 2, OK: true})
	count := func(ticks int) (snapshots, entries int) {
		for range ticks {
			n.Tick()
			n.Propose([]byte("x"))
			_, _, messages := settle(n)
			for _, m := range messages {
				if m.To != 3 {
					continue
				}
				if m.Type == InstallSnapshot {
					snapshots++
				}
				entries += len(m.Entries)
				// Node 3 is empty, so it refuses everything.
				n.Step(Message{Type: AppendReply, From: 3, To: 1, Term: 2, Match: 0})
			}
		}
		return snapshots, entries
	}
	count(1) // the first refusal
	if snapshots, entries := count(50); snapshots != 1 || entries != 0 {
		t.Errorf("in 50 ticks, %d snapshots and %d entries went to node 3; want 1 snapshot and nothing else", snapshots, entries)
	}
	if snapshots, _ := count(100); snapshots != 1 {
		t.Errorf("in 100 more ticks, %d snapshots went to node 3; want 1, in case the first was lost", snapshots)
	}
	n.Step(Message{Type: AppendReply, From: 3, To: 1, Term: 2, OK: true, Match: 5})
	settle(n)
	if n.wait[3] != 0 || n.next[3] != n.lastIndex()+1 {
		t.Errorf("node 3 has the snapshot, but the leader does not send it the entries after it")
	}
}

// What a node does with a snapshot from its leader depends on its log.
func TestInstallSnapshot(t *testing.T) {
	for _, test := range []struct {
		name            string
		index, term     uint64
		wantLog         []uint64 // terms of the entries after the snapshot
		wantStart       uint64
		installed       bool
		match, matchEnd uint64 // before and after the disk is done
	}{
		{"log is too short", 9, 3, nil, 9, true, 0, 9},
		{"entry is from an old leader", 3, 3, nil, 3, true, 0, 3},
		{"entry is already here", 2, 1, []uint64{1, 1, 2}, 0, false, 2, 2},
	} {
		n := newNodeWithLog(1, 3, []uint64{1, 1, 2}, 2, 3)
		n.Step(Message{Type: InstallSnapshot, From: 2, To: 1, Term: 3, PrevIndex: test.index, PrevTerm: test.term})
		r := n.Ready()
		if (r.Snapshot != nil) != test.installed || n.log[0].Index != test.wantStart || !slices.Equal(termsOf(n), test.wantLog) {
			t.Errorf("%s: installed=%v, log %v after %d; want %v, %v after %d", test.name,
				r.Snapshot != nil, termsOf(n), n.log[0].Index, test.installed, test.wantLog, test.wantStart)
		}
		if r.Messages[0].Match != test.match {
			t.Errorf("%s: confirmed %d before the snapshot is on the disk; want %d", test.name, r.Messages[0].Match, test.match)
		}
		n.Saved(r)
		if n.confirmed != test.matchEnd || n.committed != test.index {
			t.Errorf("%s: confirmed %d, committed %d; want %d, %d", test.name, n.confirmed, n.committed, test.matchEnd, test.index)
		}
	}
}

// The node crashed after it saved a snapshot, but before it shortened its log.
func TestRestartWithASnapshotAndAnOldLog(t *testing.T) {
	for _, test := range []struct {
		name        string
		index, term uint64
		want        []uint64
	}{
		{"the log goes on after the snapshot", 2, 1, []uint64{2}},
		{"the log ends before the snapshot", 7, 2, nil},
		{"the log is from an old leader", 2, 2, nil},
	} {
		n := newNodeWithDisk(1, Disk{
			State:    HardState{Term: 3},
			Snapshot: Snapshot{Index: test.index, Term: test.term},
			Entries:  logOf(1, 1, 2),
		}, 2, 3)
		r := n.Ready()
		if n.committed != test.index || !slices.Equal(termsOf(n), test.want) {
			t.Errorf("%s: committed %d, log %v; want %d, %v", test.name, n.committed, termsOf(n), test.index, test.want)
		}
		if !r.Rewrite || r.Start.Index != test.index || len(r.Entries) != len(test.want) {
			t.Errorf("%s: the log file must be written again: %+v", test.name, r)
		}
	}
}

// The disk is still busy with entries of an old leader when a snapshot replaces them.
func TestSaveBeforeASnapshotDoesNotCount(t *testing.T) {
	n := newNode(1, HardState{}, 2, 3)
	n.Step(Message{Type: Append, From: 2, To: 1, Term: 1, Entries: logOf(1, 1, 1, 1)})
	entries := n.Ready()
	n.Step(Message{Type: InstallSnapshot, From: 3, To: 1, Term: 2, PrevIndex: 3, PrevTerm: 2})
	snapshot := n.Ready()
	if n.Saved(entries); n.onDisk != 0 {
		t.Fatalf("entries up to %d count as saved, but they were wrong", n.onDisk)
	}
	if n.Saved(snapshot); n.onDisk != 3 {
		t.Fatalf("onDisk = %d; want 3, the end of the snapshot", n.onDisk)
	}
}
