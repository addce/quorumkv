// Package raft is the Raft consensus algorithm (https://raft.github.io/raft.pdf).
// So far it elects a leader. Copying the log comes next.
//
// A Node has no clock, no network, no disk and no goroutines. It only reacts:
//
//	Tick   a little time has passed
//	Step   a message has arrived
//	Ready  what to save and what to send now
//
// The caller does the real work. That keeps this code free of locks, and it lets the tests run
// thousands of crashes and network failures in a second, and repeat any of them exactly.
package raft

import "fmt"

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
	Append // leader to all: I am still here (and later: here are new log entries)
	AppendReply
)

func (t MessageType) String() string {
	return [...]string{"VoteRequest", "VoteReply", "Append", "AppendReply"}[t]
}

type Message struct {
	Type     MessageType
	From, To int
	Term     uint64 // the sender's term
	OK       bool   // in replies: the vote was given, or the append was accepted
}

func (m Message) String() string {
	return fmt.Sprintf("%v %d->%d term %d ok=%v", m.Type, m.From, m.To, m.Term, m.OK)
}

// HardState is what a node must remember after a crash. If it forgot its vote,
// it could vote twice in one term, and that term could get two leaders.
type HardState struct {
	Term     uint64
	VotedFor int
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

	saved  HardState // the last state given out by Ready
	outbox []Message
}

// New starts a node as a follower. saved is its state before the restart, or empty for a new node.
func New(config Config, saved HardState) *Node {
	n := &Node{config: config, term: saved.Term, votedFor: saved.VotedFor, saved: saved}
	n.resetTimer()
	return n
}

func (n *Node) ID() int      { return n.config.ID }
func (n *Node) Term() uint64 { return n.term }
func (n *Node) State() State { return n.state }

// Leader returns the leader of the current term, or None if this node does not know one.
func (n *Node) Leader() int { return n.leader }

// Ready tells the caller what to do now, in this order: if Save is true, write State to the disk.
// Then send the messages. The order matters: a vote must be on the disk before anyone hears of it.
type Ready struct {
	State    HardState
	Save     bool
	Messages []Message
}

func (n *Node) Ready() Ready {
	state := HardState{Term: n.term, VotedFor: n.votedFor}
	r := Ready{State: state, Save: state != n.saved, Messages: n.outbox}
	n.saved = state
	n.outbox = nil
	return r
}

// Tick must be called at a steady pace, for example every 10 ms.
func (n *Node) Tick() {
	n.elapsed++
	if n.state == Leader {
		if n.elapsed >= n.config.HeartbeatTicks {
			n.elapsed = 0
			n.sendToAll(Message{Type: Append})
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
		case Append:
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
	}
}

// majority is the smallest number of nodes that is more than half of the cluster.
// Two majorities always share at least one node, and that node votes only once per term.
// This is why a term cannot have two leaders.
func (n *Node) majority() int {
	nodes := len(n.config.Peers) + 1 // the others and this node
	// TODO 1: return the number of votes that is more than half of nodes.
	return nodes/2 + 1
}

// startElection runs when this node has not heard from a leader for too long.
func (n *Node) startElection() {
	n.state = Candidate
	n.term++
	n.votedFor = n.config.ID
	n.leader = None
	n.votes = map[int]bool{n.config.ID: true}
	n.resetTimer() // if nobody wins, try again later
	n.sendToAll(Message{Type: VoteRequest})
	n.checkVotes() // a cluster of one has already won
}

// handleVoteRequest answers a candidate of the current term.
func (n *Node) handleVoteRequest(m Message) {
	// TODO 3: may this node vote for m.From?
	canVote := n.votedFor == None || n.votedFor == m.From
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

func (n *Node) checkVotes() {
	if len(n.votes) >= n.majority() {
		n.state = Leader
		n.leader = n.config.ID
		n.votes = nil
		n.elapsed = 0
		n.sendToAll(Message{Type: Append}) // tell everyone at once, before they start elections too
	}
}

// handleAppend hears from the leader of the current term.
func (n *Node) handleAppend(m Message) {
	n.state = Follower // a candidate has lost
	n.leader = m.From
	n.votes = nil
	n.resetTimer()
	n.send(Message{Type: AppendReply, To: m.From, OK: true})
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

func (n *Node) sendToAll(m Message) {
	for _, peer := range n.config.Peers {
		m.To = peer
		n.send(m)
	}
}
