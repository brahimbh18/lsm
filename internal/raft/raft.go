// Package raft implements the Raft consensus algorithm (Ongaro and
// Ousterhout, "In Search of an Understandable Consensus Algorithm", 2014).
//
// The core is a pure state machine: it has no goroutines, network, clock, or
// disk. The caller drives it with three kinds of input and collects its
// output:
//
//   - Tick advances its logical clock by one tick (time passing).
//   - Step delivers a message from another node.
//   - Messages returns the messages it wants sent to other nodes.
//
// Because nothing happens unless the caller makes it happen, a test can run
// a whole cluster in one goroutine and reproduce any ordering of events,
// including lost, delayed, and reordered messages, from a random seed.
//
// Step 1 implements leader election only: there is no log yet, so
// AppendEntries is used purely as the leader's heartbeat.
package raft

import (
	"errors"
	"fmt"
	"math/rand"
)

// State is a node's role. Every node starts as a follower.
type State int

const (
	// Follower answers requests from candidates and the leader and starts
	// an election if it hears nothing for an election timeout.
	Follower State = iota
	// Candidate is campaigning to become leader for its current term.
	Candidate
	// Leader won the election for its current term and sends heartbeats so
	// that no other node starts an election.
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// Config configures one node.
type Config struct {
	// ID is this node's ID; it must not be None.
	ID NodeID
	// Peers lists every voting member of the group, including ID.
	Peers []NodeID
	// ElectionTick is the base election timeout in ticks. Each timeout is
	// drawn at random from [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is how often, in ticks, the leader sends heartbeats. It
	// must be smaller than ElectionTick, or followers would time out between
	// heartbeats.
	HeartbeatTick int
	// Rand is the source for randomized election timeouts. Nil uses a source
	// seeded with ID. Tests pass a seeded source to reproduce a run.
	Rand *rand.Rand
}

// Status is a snapshot of a node's role and term, for tests and debugging.
type Status struct {
	ID     NodeID
	State  State
	Term   uint64
	Leader NodeID
}

// Raft is one node's Raft state machine.
type Raft struct {
	id    NodeID
	peers []NodeID

	// Persistent state on every node (paper figure 2). From step 4 on, both
	// must be saved to disk before the node answers any message.
	//
	// term is the latest term this node has seen. It only ever increases.
	term uint64
	// votedFor is the candidate this node voted for in term, or None.
	votedFor NodeID

	state  State
	leader NodeID // the leader of term, if known

	// votes records the vote responses a candidate received in this term.
	votes map[NodeID]bool

	electionTick  int
	heartbeatTick int
	rand          *rand.Rand
	// electionElapsed counts ticks since the timer was last reset. A
	// follower or candidate campaigns when it reaches electionTimeout.
	electionElapsed int
	electionTimeout int
	// heartbeatElapsed counts ticks since the leader's last heartbeat.
	heartbeatElapsed int

	// msgs is the outbox, drained by Messages.
	msgs []Message
}

// New returns a node in the follower state at term 0.
func New(config Config) (*Raft, error) {
	if config.ID == None {
		return nil, errors.New("raft: ID must not be None")
	}
	if config.HeartbeatTick <= 0 || config.ElectionTick <= config.HeartbeatTick {
		return nil, errors.New("raft: need 0 < HeartbeatTick < ElectionTick")
	}
	seen := make(map[NodeID]bool, len(config.Peers))
	for _, peer := range config.Peers {
		if peer == None || seen[peer] {
			return nil, fmt.Errorf("raft: invalid or duplicate peer %d", peer)
		}
		seen[peer] = true
	}
	if !seen[config.ID] {
		return nil, fmt.Errorf("raft: Peers must include ID %d", config.ID)
	}
	random := config.Rand
	if random == nil {
		random = rand.New(rand.NewSource(int64(config.ID)))
	}
	r := &Raft{
		id:            config.ID,
		peers:         append([]NodeID(nil), config.Peers...),
		electionTick:  config.ElectionTick,
		heartbeatTick: config.HeartbeatTick,
		rand:          random,
	}
	r.becomeFollower(0, None)
	return r, nil
}

// Status reports the node's current role, term, and known leader.
func (r *Raft) Status() Status {
	return Status{ID: r.id, State: r.state, Term: r.term, Leader: r.leader}
}

// Messages returns the messages produced since the last call and clears the
// outbox. The caller is responsible for delivering them.
func (r *Raft) Messages() []Message {
	msgs := r.msgs
	r.msgs = nil
	return msgs
}

// Tick advances the node's logical clock by one tick.
func (r *Raft) Tick() {
	if r.state == Leader {
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTick {
			r.heartbeatElapsed = 0
			r.broadcastHeartbeat()
		}
		return
	}
	// A follower that hears nothing from a leader, or a candidate whose
	// election did not finish (for example a split vote), starts a new one.
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.campaign()
	}
}

// Step processes one message from another node.
func (r *Raft) Step(m Message) error {
	if m.To != r.id {
		return fmt.Errorf("raft: message for node %d delivered to node %d", m.To, r.id)
	}

	// Term rules, which apply to every message (paper figure 2, "Rules for
	// Servers"):
	switch {
	case m.Term > r.term:
		// A newer term exists: whatever our role, we are now a follower in
		// that term. Only an AppendEntries tells us who the leader is; a
		// RequestVote comes from a candidate that has not won yet.
		leader := None
		if m.Type == MsgAppendEntries {
			leader = m.From
		}
		r.becomeFollower(m.Term, leader)
	case m.Term < r.term:
		// The sender is behind. Reject its requests and include our term in
		// the reply, so it learns about the newer term and steps down.
		// Stale responses are answers to requests from an old term of ours,
		// so they are simply ignored.
		switch m.Type {
		case MsgRequestVote:
			r.send(Message{Type: MsgRequestVoteResponse, To: m.From, Granted: false})
		case MsgAppendEntries:
			r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: false})
		}
		return nil
	}

	// From here on, m.Term == r.term.
	switch m.Type {
	case MsgRequestVote:
		r.handleRequestVote(m)
	case MsgRequestVoteResponse:
		r.handleRequestVoteResponse(m)
	case MsgAppendEntries:
		r.handleAppendEntries(m)
	case MsgAppendEntriesResponse:
		// Step 1 has no log, so there is nothing to track yet.
	default:
		return fmt.Errorf("raft: unknown message type %v", m.Type)
	}
	return nil
}

// handleRequestVote decides whether to vote for a candidate in the current
// term. Each node votes at most once per term, first come first served; that
// is what makes it impossible for two candidates to both reach a majority in
// the same term. Voting again for the same candidate is allowed, because
// the candidate may resend its request if the first reply was lost.
//
// Step 3 adds the second condition from the paper: the candidate's log must
// be at least as up to date as ours.
func (r *Raft) handleRequestVote(m Message) {
	grant := r.votedFor == None || r.votedFor == m.From
	if grant {
		r.votedFor = m.From
		// Granting a vote resets our election timer: a candidate we just
		// voted for should get the chance to win before we start competing.
		r.resetElectionTimer()
	}
	r.send(Message{Type: MsgRequestVoteResponse, To: m.From, Granted: grant})
}

// handleRequestVoteResponse counts votes and makes the candidate leader once
// a majority of the group (including itself) has voted for it.
func (r *Raft) handleRequestVoteResponse(m Message) {
	if r.state != Candidate {
		return // a late response after we already won or stepped down
	}
	r.votes[m.From] = m.Granted
	granted := 0
	for _, vote := range r.votes {
		if vote {
			granted++
		}
	}
	if granted >= r.quorum() {
		r.becomeLeader()
	}
}

// handleAppendEntries handles the leader's heartbeat for the current term.
func (r *Raft) handleAppendEntries(m Message) {
	switch r.state {
	case Leader:
		// Two leaders in one term would mean two candidates each got a
		// majority of votes in that term, which one-vote-per-term rules out.
		panic(fmt.Sprintf("raft: node %d is leader of term %d and received AppendEntries from node %d in the same term",
			r.id, r.term, m.From))
	case Candidate:
		// Another candidate won this term's election; accept it.
		r.becomeFollower(r.term, m.From)
	default:
		r.leader = m.From
		r.resetElectionTimer()
	}
	r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: true})
}

// campaign starts an election: move to a new term, vote for ourselves, and
// ask every other node for its vote.
func (r *Raft) campaign() {
	r.becomeCandidate()
	if r.quorum() == 1 {
		// A single-node group: our own vote is a majority.
		r.becomeLeader()
		return
	}
	for _, peer := range r.peers {
		if peer != r.id {
			r.send(Message{Type: MsgRequestVote, To: peer})
		}
	}
}

func (r *Raft) becomeFollower(term uint64, leader NodeID) {
	if term > r.term {
		r.term = term
		r.votedFor = None // a new term starts with no vote cast
	}
	r.state = Follower
	r.leader = leader
	r.votes = nil
	r.resetElectionTimer()
}

func (r *Raft) becomeCandidate() {
	r.term++
	r.votedFor = r.id
	r.state = Candidate
	r.leader = None
	r.votes = map[NodeID]bool{r.id: true}
	r.resetElectionTimer()
}

func (r *Raft) becomeLeader() {
	r.state = Leader
	r.leader = r.id
	r.votes = nil
	r.heartbeatElapsed = 0
	// Announce the win right away, so other candidates of this term step
	// down and followers reset their timers.
	r.broadcastHeartbeat()
}

func (r *Raft) broadcastHeartbeat() {
	for _, peer := range r.peers {
		if peer != r.id {
			r.send(Message{Type: MsgAppendEntries, To: peer})
		}
	}
}

// resetElectionTimer restarts the election timer with a new random timeout
// in [electionTick, 2*electionTick). The randomness is what breaks ties:
// if all nodes used the same timeout, they would keep starting elections at
// the same moment and splitting the vote forever.
func (r *Raft) resetElectionTimer() {
	r.electionElapsed = 0
	r.electionTimeout = r.electionTick + r.rand.Intn(r.electionTick)
}

// quorum is the number of votes that makes a majority of the group.
func (r *Raft) quorum() int {
	return len(r.peers)/2 + 1
}

// send queues a message, stamping it with this node's ID and current term.
func (r *Raft) send(m Message) {
	m.From = r.id
	m.Term = r.term
	r.msgs = append(r.msgs, m)
}
