// Package raft is the Raft consensus algorithm (https://raft.github.io/raft.pdf).
// It elects a leader, and the leader copies its log to the other nodes.
//
// A Node has no clock, no network, no disk and no goroutines. It only reacts:
//
//	Tick     a little time has passed
//	Step     a message has arrived
//	Propose  a client wants to change something
//	Ready    what to save, what to send and what to apply now
//	Saved    the disk has finished
//	Compact  a snapshot is on the disk, so the start of the log can go
//
// The caller does the real work. That keeps this code free of locks, and it lets the tests run
// thousands of crashes and network failures in a second, and repeat any of them exactly.
package raft

import (
	"fmt"
	"slices"
)

type State int

const (
	Follower  State = iota // listens to a leader
	Candidate              // asks the others for their votes
	Leader                 // at most one per term
)

func (s State) String() string { return [...]string{"follower", "candidate", "leader"}[s] }

// None is the ID of no node. Real IDs start at 1.
const None = 0

type MessageType int

const (
	VoteRequest MessageType = iota // candidate to all: please vote for me
	VoteReply
	Append // leader to one follower: new log entries, or none just to say "I am still here"
	AppendReply
	InstallSnapshot // leader to a follower that needs entries the leader has dropped; also answered by AppendReply
)

func (t MessageType) String() string {
	return [...]string{"VoteRequest", "VoteReply", "Append", "AppendReply", "InstallSnapshot"}[t]
}

type Message struct {
	Type     MessageType
	From, To int
	Term     uint64 // the sender's term

	// VoteRequest: the end of the candidate's log.
	LastIndex, LastTerm uint64

	// Append: the entry right before Entries, the new entries, and how far the leader has committed.
	PrevIndex, PrevTerm uint64
	Entries             []Entry
	Commit              uint64

	// InstallSnapshot: the data after all entries up to PrevIndex.
	Data []byte

	// VoteReply: the vote was given. AppendReply: the entries were accepted.
	OK bool
	// AppendReply: if OK, the follower's log is the same as the leader's up to Match.
	// If not, the leader should try again with entries from Match+1.
	// Match counts only entries on the follower's disk.
	Match uint64

	// Append and AppendReply: the reply repeats the number, see RequestRead.
	Round uint64
}

func (m Message) String() string {
	return fmt.Sprintf("%v %d->%d term %d prev %d/%d entries %d commit %d ok=%v match %d",
		m.Type, m.From, m.To, m.Term, m.PrevIndex, m.PrevTerm, len(m.Entries), m.Commit, m.OK, m.Match)
}

// Entry is one line of the log. Raft does not look at Data. A new leader adds an entry without Data.
type Entry struct {
	Index uint64 // 1, 2, 3, ...
	Term  uint64 // the term of the leader that created it
	Data  []byte
}

// Snapshot is the data after all entries up to Index. With it, nobody needs those entries any more.
// Raft does not look at Data.
type Snapshot struct {
	Index, Term uint64 // of the last entry
	Data        []byte
}

// One message has at most maxEntries entries, and stops after maxBytes of data.
const (
	maxEntries = 1024
	maxBytes   = 1 << 20
)

// HardState is what a node must remember after a crash, together with its log. If it forgot its
// vote, it could vote twice in one term, and that term could get two leaders.
type HardState struct {
	Term     uint64
	VotedFor int
}

// Disk is everything a node finds on its disk when it starts. It is empty for a new node.
type Disk struct {
	State    HardState
	Snapshot Snapshot
	Start    Entry // the last entry before the log; it has no Data
	Entries  []Entry
}

type Config struct {
	ID    int
	Peers []int // the other nodes
	// A follower that hears nothing for ElectionTicks to 2*ElectionTicks-1 ticks starts an election.
	ElectionTicks  int
	HeartbeatTicks int
	// Rand returns a random number from 0 to n-1.
	Rand func(n int) int
}

type Node struct {
	config Config

	term     uint64 // like the number of an election; it only goes up
	votedFor int    // who got this node's vote in this term

	state   State
	leader  int          // the leader of this term, if known
	votes   map[int]bool // candidate only: who voted for this node
	elapsed int          // ticks since the last sign of a leader; for a leader, since its last heartbeat
	timeout int          // a follower or candidate starts an election when elapsed gets here

	// log[0] is not a real entry. It stands for everything before the first entry, which is in the
	// snapshot. So the first entry has a predecessor like all others.
	log       []Entry
	snapshot  Snapshot
	committed uint64 // entries up to here are on a majority of nodes and can never change

	next  map[int]uint64 // leader only: the next entry to send to each follower
	match map[int]uint64 // leader only: each follower's log equals this one up to here
	wait  map[int]int    // leader only: ticks to wait for a follower that was sent a snapshot

	round     uint64         // leader only: counts the calls of RequestRead
	roundSent uint64         // the last round that was sent to everyone
	acked     map[int]uint64 // the last round each follower has answered

	saved      HardState // the last state given out by Ready
	savedIndex uint64    // the last entry given out by Ready to be saved
	applied    uint64    // the last entry given out by Ready to be applied
	outbox     []Message
	installed  bool // the snapshot came from the leader, and Ready has to give it out
	rewrite    bool // the log has a new start, and Ready has to give out all of it

	// The disk is slow, so the node goes on working while it writes.
	stateOnDisk HardState // the last state that is really on the disk
	onDisk      uint64    // the entries up to here are really on the disk
	cuts        int       // how often a leader replaced entries of this log

	checked   uint64 // follower only: the log equals the leader's up to here
	confirmed uint64 // follower only: the leader was told about the entries up to here
}

// New starts a node as a follower, with what it saved before the restart.
func New(config Config, disk Disk) *Node {
	n := &Node{config: config, term: disk.State.Term, votedFor: disk.State.VotedFor, saved: disk.State, stateOnDisk: disk.State}
	n.log = append([]Entry{disk.Start}, disk.Entries...)
	n.savedIndex = n.lastIndex()
	if disk.Snapshot.Index > disk.Start.Index {
		n.startAfter(disk.Snapshot) // it crashed between saving the snapshot and shortening the log
	}
	n.snapshot = disk.Snapshot
	n.committed, n.applied = n.snapshot.Index, n.snapshot.Index
	n.onDisk = n.lastIndex()
	n.resetTimer()
	return n
}

func (n *Node) ID() int      { return n.config.ID }
func (n *Node) Term() uint64 { return n.term }
func (n *Node) State() State { return n.state }

// Committed is the index of the last entry that can never change.
func (n *Node) Committed() uint64 { return n.committed }

// Leader returns the leader of the current term, or None if this node does not know one.
func (n *Node) Leader() int { return n.leader }

// Ready tells the caller what to do now:
//
//   - Send Messages.
//   - If there is a Snapshot, replace all data with it. Then apply Committed, in order. Then answer
//     the reads up to ReadRound, see RequestRead.
//   - Write to the disk, in this order: Snapshot; State if Save is true; Entries. The first entry
//     replaces a saved entry with the same index and everything after it. If Rewrite is true, start a
//     new log file with Start, State and Entries instead, and drop the old one. When all of that is
//     on the disk, send AfterSave and call Saved.
//
// The caller does not have to wait for the disk before it calls Ready again. But the writes have to
// happen in the order of the calls.
type Ready struct {
	Messages  []Message
	Snapshot  *Snapshot
	Committed []Entry
	ReadRound uint64

	State     HardState
	Save      bool
	Rewrite   bool
	Start     Entry
	Entries   []Entry
	AfterSave []Message

	cuts int
}

// NeedsDisk reports whether the caller has to do the last step, including the call of Saved.
func (r Ready) NeedsDisk() bool {
	return r.Save || r.Rewrite || len(r.Entries) > 0 || len(r.AfterSave) > 0
}

func (n *Node) Ready() Ready {
	// Send new entries only now. If the caller calls Propose many times and then Ready once,
	// they all travel in one message.
	if n.state == Leader {
		for _, peer := range n.config.Peers {
			if n.wait[peer] == 0 && n.next[peer] <= n.lastIndex() || n.roundSent < n.round {
				n.sendAppend(peer)
			}
		}
		n.roundSent = n.round
	}
	state := HardState{Term: n.term, VotedFor: n.votedFor}
	r := Ready{
		State:     state,
		Save:      state != n.saved,
		Rewrite:   n.rewrite,
		Start:     n.log[0],
		Entries:   n.entries(n.savedIndex+1, n.lastIndex()),
		Committed: n.entries(n.applied+1, n.committed),
		ReadRound: n.confirmedRound(),
		cuts:      n.cuts,
	}
	if n.installed {
		snapshot := n.snapshot
		r.Snapshot = &snapshot
	}
	// A message tells others about this node's term, and maybe its vote. If the node could still
	// forget them in a crash, the message has to wait.
	if state == n.stateOnDisk {
		r.Messages = n.outbox
	} else {
		r.AfterSave = n.outbox
	}
	n.saved = state
	n.savedIndex = n.lastIndex()
	n.applied = n.committed
	n.outbox, n.installed, n.rewrite = nil, false, false
	return r
}

// Saved tells the node that everything r wanted on the disk is there.
func (n *Node) Saved(r Ready) {
	n.stateOnDisk = r.State
	// If a leader has replaced entries since this Ready, some of these entries may be gone from the
	// log, or be on the disk now but about to be replaced there. So wait for the next write, which
	// has the new entries.
	if r.cuts == n.cuts {
		if r.Rewrite {
			n.onDisk = max(n.onDisk, r.Start.Index) // they are in the snapshot
		}
		if len(r.Entries) > 0 {
			n.onDisk = r.Entries[len(r.Entries)-1].Index
		}
	}
	if n.state == Leader {
		n.checkCommit()
	} else if n.leader != None && min(n.checked, n.onDisk) > n.confirmed {
		n.confirm(0)
	}
}

// Compact tells the node that a snapshot is on the disk, so that it can drop the start of its log.
// The snapshot must have exactly the entries up to its Index applied, all of them given out by Ready.
func (n *Node) Compact(s Snapshot) {
	if s.Index > n.log[0].Index { // otherwise, a newer one came from the leader in the meantime
		n.startAfter(s)
	}
}

// startAfter makes the log start after the last entry of the snapshot. If the log has that entry,
// what follows it stays. If not, the log ends earlier or comes from an old leader, and all of it goes.
func (n *Node) startAfter(s Snapshot) {
	var rest []Entry
	if n.has(s.Index, s.Term) {
		rest = n.entries(s.Index+1, n.lastIndex())
	}
	n.log = append([]Entry{{Index: s.Index, Term: s.Term}}, rest...) // a copy, so the old memory is free
	n.snapshot = s
	n.savedIndex = s.Index // the new log file needs all that follows
	n.rewrite = true
}

// Propose adds a change to the log. Only the leader can do that; on other nodes ok is false.
// The change is safe when an entry with this index and this term comes out of Ready as Committed.
// If another entry comes out at this index, the change is lost and the client must try again.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.state != Leader {
		return 0, 0, false
	}
	n.appendToOwnLog(data)
	return n.lastIndex(), n.term, true
}

// RequestRead prepares a read that is guaranteed to see every write confirmed before it.
//
// A leader cannot just read its own data. It may be cut off from the others, who elected a new
// leader and accepted newer writes. So it first asks everyone, and a majority must answer that it
// is still their leader. When Ready returns a ReadRound of at least round, that has happened, and
// the data with all of Committed applied is new enough.
//
// ok is false if this node is not the leader, or if it is so new that it does not know yet which
// entries are committed. Many reads can share one round.
func (n *Node) RequestRead() (round uint64, ok bool) {
	if n.state != Leader || n.termAt(n.committed) != n.term {
		return 0, false
	}
	n.round++
	return n.round, true
}

// confirmedRound is the last round that a majority has answered, counting this node.
func (n *Node) confirmedRound() uint64 {
	if n.state != Leader {
		return 0
	}
	rounds := []uint64{n.round}
	for _, peer := range n.config.Peers {
		rounds = append(rounds, n.acked[peer])
	}
	slices.Sort(rounds)
	return rounds[len(rounds)-n.majority()]
}

// Tick must be called at a steady pace, for example every 10 ms.
func (n *Node) Tick() {
	n.elapsed++
	if n.state == Leader {
		if n.elapsed >= n.config.HeartbeatTicks {
			n.elapsed = 0
			for _, peer := range n.config.Peers {
				n.sendAppend(peer)
			}
		}
		for peer, ticks := range n.wait {
			n.wait[peer] = max(0, ticks-1)
		}
	} else if n.elapsed >= n.timeout {
		n.startElection()
	}
}

// Step handles one message from another node.
func (n *Node) Step(m Message) {
	if m.Term > n.term {
		// Someone is in a newer term, so whatever this node was doing is out of date.
		n.becomeFollower(m.Term)
	}
	if m.Term < n.term {
		// The sender is out of date. The reply carries the newer term, which makes it step down.
		switch m.Type {
		case VoteRequest:
			n.send(Message{Type: VoteReply, To: m.From})
		case Append, InstallSnapshot:
			n.send(Message{Type: AppendReply, To: m.From})
		}
		return
	}

	switch m.Type {
	case VoteRequest:
		n.handleVoteRequest(m)
	case VoteReply:
		n.handleVoteReply(m)
	case Append:
		n.handleAppend(m)
	case AppendReply:
		n.handleAppendReply(m)
	case InstallSnapshot:
		n.handleSnapshot(m)
	}
}

// majority is the smallest number of nodes that is more than half of the cluster.
// Two majorities always share at least one node, and that node votes only once per term.
// This is why a term cannot have two leaders.
func (n *Node) majority() int {
	nodes := len(n.config.Peers) + 1 // the others and this node
	return nodes/2 + 1
}

// startElection runs when this node has not heard from a leader for too long.
func (n *Node) startElection() {
	n.state = Candidate
	n.term++
	n.votedFor = n.config.ID
	n.leader = None
	n.checked, n.confirmed = 0, 0
	n.votes = map[int]bool{n.config.ID: true}
	n.resetTimer() // if nobody wins, try again later
	for _, peer := range n.config.Peers {
		n.send(Message{Type: VoteRequest, To: peer, LastIndex: n.lastIndex(), LastTerm: n.termAt(n.lastIndex())})
	}
	n.checkVotes() // a cluster of one has already won
}

// handleVoteRequest answers a candidate of the current term.
func (n *Node) handleVoteRequest(m Message) {
	canVote := (n.votedFor == None || n.votedFor == m.From) && n.isUpToDate(m.LastIndex, m.LastTerm)
	if canVote {
		n.votedFor = m.From
		n.resetTimer() // give the candidate time to win
	}
	n.send(Message{Type: VoteReply, To: m.From, OK: canVote})
}

func (n *Node) handleVoteReply(m Message) {
	if n.state != Candidate || !m.OK {
		return
	}
	n.votes[m.From] = true // a map, so that a repeated message does not count twice
	n.checkVotes()
}

// isUpToDate reports whether a candidate's log is at least as good as this node's log.
// The log with the later last term is better. If the last terms are equal, the longer log is.
//
// Every committed entry is on a majority of nodes, and a winner needs votes from a majority. So at
// least one voter has the entry, and refuses candidates without it. A leader never misses one.
func (n *Node) isUpToDate(lastIndex, lastTerm uint64) bool {
	myIndex := n.lastIndex()
	myTerm := n.termAt(myIndex)
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}

func (n *Node) checkVotes() {
	if len(n.votes) < n.majority() {
		return
	}
	n.state = Leader
	n.leader = n.config.ID
	n.votes = nil
	n.elapsed = 0
	n.next = map[int]uint64{}
	n.match = map[int]uint64{}
	n.acked = map[int]uint64{}
	n.wait = map[int]int{}
	n.round, n.roundSent = 0, 0
	for _, peer := range n.config.Peers {
		n.next[peer] = n.lastIndex() + 1 // a guess; a follower that misses entries will say so
	}
	// A leader may only commit entries of its own term (see checkCommit). This empty one lets it
	// commit everything before it right away, instead of waiting for the next client.
	n.appendToOwnLog(nil)
}

// appendToOwnLog adds an entry to the leader's log. Ready sends it to the others, and they can
// save it at the same time as the leader.
func (n *Node) appendToOwnLog(data []byte) {
	n.log = append(n.log, Entry{Index: n.lastIndex() + 1, Term: n.term, Data: data})
}

// sendAppend sends a follower the entries it does not have yet. With none, it is a heartbeat.
func (n *Node) sendAppend(peer int) {
	if start := n.log[0].Index; n.next[peer] <= start {
		// The follower needs entries that are not in the log any more. The snapshot can take a while,
		// so until the follower has it, or for some time, send only heartbeats.
		if n.wait[peer] == 0 {
			n.send(Message{
				Type: InstallSnapshot, To: peer,
				PrevIndex: n.snapshot.Index, PrevTerm: n.snapshot.Term, Data: n.snapshot.Data,
				Round: n.round,
			})
			n.wait[peer] = 10 * n.config.ElectionTicks
		}
		n.next[peer] = start + 1
	}
	prev := n.next[peer] - 1
	last, bytes := prev, 0
	for n.wait[peer] == 0 && last < n.lastIndex() && last < prev+maxEntries && bytes < maxBytes {
		last++
		bytes += len(n.at(last).Data)
	}
	n.send(Message{
		Type: Append, To: peer,
		PrevIndex: prev, PrevTerm: n.termAt(prev),
		Entries: n.entries(prev+1, last),
		Commit:  n.committed,
		Round:   n.round,
	})
	// Expect that they arrive, so that the next message does not repeat them. If this message is
	// lost, the follower refuses the next one, and handleAppendReply goes back.
	n.next[peer] = last + 1
}

// follow accepts the sender of an Append or InstallSnapshot as the leader of the current term.
func (n *Node) follow(leader int) {
	n.state = Follower // a candidate has lost
	n.leader = leader
	n.votes = nil
	n.resetTimer()
}

func (n *Node) handleAppend(m Message) {
	n.follow(m.From)
	// Accept the entries only if the entry before them is the same as the leader's. That entry was
	// accepted by the same rule, and so on back to the start. So the whole log is the same.
	if !n.has(m.PrevIndex, m.PrevTerm) {
		n.send(Message{Type: AppendReply, To: m.From, Match: n.lastPossibleMatch(m.PrevIndex), Round: m.Round})
		return
	}
	for i, e := range m.Entries {
		if n.has(e.Index, e.Term) {
			continue // already here; do not cut the log, this can be an old message
		}
		if e.Index <= n.committed {
			panic(fmt.Sprintf("raft: node %d must replace the committed entry %d", n.config.ID, e.Index))
		}
		if e.Index <= n.lastIndex() {
			// The rest of this log came from a leader that lost its place. Cut it off. The third
			// index makes the next append copy, because messages on their way still use this array.
			keep := e.Index - n.log[0].Index
			n.log = n.log[:keep:keep]
			n.savedIndex = min(n.savedIndex, e.Index-1)
			n.onDisk = min(n.onDisk, e.Index-1)
			n.cuts++
		}
		n.log = append(n.log, m.Entries[i:]...)
		break
	}
	last := m.PrevIndex + uint64(len(m.Entries)) // after last, this log may still differ from the leader's
	n.committed = max(n.committed, min(m.Commit, last))
	n.checked = max(n.checked, last)
	n.confirm(m.Round)
}

// handleSnapshot replaces everything this node has, because the entries it would need next are not
// in the leader's log any more.
func (n *Node) handleSnapshot(m Message) {
	n.follow(m.From)
	if m.PrevIndex > n.committed { // otherwise it is old
		if !n.has(m.PrevIndex, m.PrevTerm) {
			n.onDisk = min(n.onDisk, n.committed) // the rest of the saved log may be wrong
			n.cuts++
			n.startAfter(Snapshot{Index: m.PrevIndex, Term: m.PrevTerm, Data: m.Data})
			n.installed = true
			n.applied = m.PrevIndex
		}
		n.committed = m.PrevIndex
	}
	n.checked = max(n.checked, m.PrevIndex)
	n.confirm(m.Round)
}

// confirm tells the leader which entries it can count on. It must not count on entries that are
// not on the disk yet, because this node would lose them in a crash. Saved confirms those later.
// But the round is answered at once, so a read does not wait for the disk.
func (n *Node) confirm(round uint64) {
	n.confirmed = min(n.checked, n.onDisk)
	n.send(Message{Type: AppendReply, To: n.leader, OK: true, Match: n.confirmed, Round: round})
}

// lastPossibleMatch is where the leader should try next after the entry at prev did not fit.
// It skips a whole term at once, because going back one entry per message can take very long.
func (n *Node) lastPossibleMatch(prev uint64) uint64 {
	if prev > n.lastIndex() {
		return n.lastIndex()
	}
	wrong := n.termAt(prev)
	for prev > n.committed && n.termAt(prev) == wrong {
		prev--
	}
	return prev
}

func (n *Node) handleAppendReply(m Message) {
	if n.state != Leader {
		return
	}
	n.acked[m.From] = max(n.acked[m.From], m.Round) // even a refusal says "you are my leader"
	if !m.OK {
		// Go back, but never behind what the follower confirmed: replies can arrive late.
		// Ready sends the entries again.
		n.next[m.From] = max(m.Match, n.match[m.From]) + 1
		return
	}
	if m.Match > n.match[m.From] {
		n.match[m.From] = m.Match
		n.wait[m.From] = 0
		n.next[m.From] = max(n.next[m.From], m.Match+1)
		n.checkCommit()
	}
}

// checkCommit moves committed forward to the last entry that is on a majority of nodes.
func (n *Node) checkCommit() {
	for index := n.lastIndex(); index > n.committed; index-- {
		copies := 0
		if n.onDisk >= index {
			copies = 1 // this node's own copy
		}
		for _, match := range n.match {
			if match >= index {
				copies++
			}
		}
		// The entry must also be from this term. An older entry can be on a majority and still be
		// replaced by a later leader (figure 8 in the paper). Once an entry of this term is
		// committed, everything before it is safe too.
		if copies >= n.majority() && n.termAt(index) == n.term {
			n.committed = index
			return
		}
	}
}

func (n *Node) becomeFollower(term uint64) {
	if n.state == Leader {
		n.resetTimer() // a leader counts heartbeats, not the time to an election
	}
	n.state = Follower
	n.term = term
	n.votedFor = None // a new term, a new vote
	n.leader = None
	n.votes = nil
	n.next, n.match, n.acked, n.wait = nil, nil, nil, nil
	n.checked, n.confirmed = 0, 0
}

// resetTimer picks a new random timeout. If all nodes waited equally long, they would all start
// an election at the same moment, all vote for themselves, and nobody would win.
func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.config.ElectionTicks + n.config.Rand(n.config.ElectionTicks)
}

func (n *Node) send(m Message) {
	m.From = n.config.ID
	m.Term = n.term
	n.outbox = append(n.outbox, m)
}

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }

// at returns the entry with this index. It must be in the log, or be the one right before it.
func (n *Node) at(index uint64) Entry { return n.log[index-n.log[0].Index] }

func (n *Node) termAt(index uint64) uint64 { return n.at(index).Term }

// has reports whether this node has the same entry. Everything in the snapshot was committed, and a
// committed entry is the same on every node.
func (n *Node) has(index, term uint64) bool {
	return index <= n.log[0].Index || index <= n.lastIndex() && n.termAt(index) == term
}

// entries returns the entries from first to last, both included.
func (n *Node) entries(first, last uint64) []Entry {
	if first > last {
		return nil
	}
	start := n.log[0].Index
	return n.log[first-start : last-start+1 : last-start+1]
}
