// Package raft implements the Raft consensus algorithm (Ongaro and
// Ousterhout, "In Search of an Understandable Consensus Algorithm", 2014).
//
// The core is a pure state machine: it has no goroutines, network, clock, or
// disk. The caller drives it with inputs and collects its output:
//
//   - Tick advances its logical clock by one tick (time passing).
//   - Step delivers a message from another node.
//   - Propose (leader only) adds a command to the log.
//   - Ready returns the work produced since the last call: state to save,
//     messages to send, and committed entries to apply, in that order.
//
// Because nothing happens unless the caller makes it happen, a test can run
// a whole cluster in one goroutine and reproduce any ordering of events,
// including lost, delayed, and reordered messages, from a random seed.
//
// Implemented so far: leader election (step 1), log replication (step 2),
// commitment with the election restriction (step 3), persistence with
// restart from saved state (step 4), log compaction with snapshots (step 5),
// PreVote (step 6), linearizable reads with ReadIndex (step 10), and
// single-server membership changes with learners (step 11).
package raft

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
)

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// DefaultMaxEntriesPerMessage is used when Config.MaxEntriesPerMessage is 0.
const DefaultMaxEntriesPerMessage = 64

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
	// PreCandidate is checking, with PreVote, whether a majority would vote
	// for it before it starts a real election (and raises its term).
	PreCandidate
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	case PreCandidate:
		return "pre-candidate"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// Config configures one node.
type Config struct {
	// ID is this node's ID; it must not be None.
	ID NodeID
	// Peers lists the group's initial voters. A node joining an existing
	// group is not among them: it waits, without starting elections, until
	// a leader adds it (it then learns the current members from the log or
	// a snapshot). After a restart, members saved in the snapshot and log
	// take precedence.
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

	// Snapshot, HardState, and Entries restore a node from what it saved
	// before it stopped (zero values for a brand-new node): Snapshot is the
	// position the log was compacted to (Data unused), and Entries are the
	// entries after it. Applied is how far the caller's state machine got;
	// it must be at least Snapshot.Index; entries after it are handed out
	// again.
	Snapshot  Snapshot
	HardState HardState
	Entries   []Entry
	Applied   uint64
	// MaxEntriesPerMessage caps how many entries one AppendEntries carries,
	// so a far-behind follower catches up in bounded messages
	// (default DefaultMaxEntriesPerMessage).
	MaxEntriesPerMessage int
}

// HardState is the part of a node's state that must be on stable storage
// before it sends any message (paper figure 2, "persistent state"): the
// current term and the vote cast in it, which together make "one vote per
// term" survive a crash, plus the commit index, so a restarted node can
// re-apply committed entries without waiting for a leader.
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// Ready is a batch of work produced by the node. The caller must handle it
// in this order before calling Ready again:
//
//  1. Save: if HardStateChanged, store HardState; if Entries is not empty,
//     remove every stored entry with Index >= Entries[0].Index and store
//     Entries. Make both durable (fsync).
//  2. Send Messages.
//  3. Apply CommittedEntries to the state machine, in order.
//
// Saving before sending is what makes promises survive a crash: a vote or an
// accepted entry is on disk before anyone hears about it.
type Ready struct {
	HardState        HardState
	HardStateChanged bool
	Entries          []Entry
	Messages         []Message
	CommittedEntries []Entry
	// ReadStates answers ReadIndex requests. A read with OK may be served
	// once the state machine has applied Index; one without OK failed
	// because this node stopped being leader.
	ReadStates []ReadState
	// Snapshot, when set, arrived from the leader: save it (with its Data)
	// and the HardState, replace the stored log with Entries, and restore
	// the state machine from Data before applying CommittedEntries.
	Snapshot *Snapshot
	// Compacted, when set, is the new compaction point after Compact: the
	// stored log may drop every entry up to Compacted.Index.
	Compacted *Snapshot
}

// ReadState is the answer to one ReadIndex request.
type ReadState struct {
	ID    uint64
	Index uint64
	OK    bool
}

// Status is a snapshot of a node's role and term, for tests and debugging.
type Status struct {
	ID        NodeID
	State     State
	Term      uint64
	Leader    NodeID
	Voters    []NodeID
	Learners  []NodeID
	LastIndex uint64
	Commit    uint64
	Applied   uint64
	// SnapshotIndex is where the log starts: entries up to it are compacted.
	SnapshotIndex uint64
	// QuorumActive, on a leader, reports whether a majority of voters
	// answered it during the last election timeout. A leader cut off from
	// the majority keeps leading (it learns of a newer term only when it
	// hears from the others again), so this is how to tell it apart.
	// Always false on other nodes.
	QuorumActive bool
}

// Raft is one node's Raft state machine.
type Raft struct {
	id NodeID
	// voters and learners (sorted) are the current members: the latest
	// configuration in the log, committed or not. snapVoters and
	// snapLearners are the members as of the compaction point.
	voters       []NodeID
	learners     []NodeID
	snapVoters   []NodeID
	snapLearners []NodeID
	// pendingConfIndex is the index of the latest membership change in the
	// log; another may be proposed only once it has committed.
	pendingConfIndex uint64

	// Persistent state on every node (paper figure 2). From step 4 on, both
	// must be saved to disk before the node answers any message.
	//
	// term is the latest term this node has seen. It only ever increases.
	term uint64
	// votedFor is the candidate this node voted for in term, or None.
	votedFor NodeID
	// log holds the entries after the compaction point: log[i] has Index
	// snapIndex+i+1. Entries up to snapIndex were compacted away; snapTerm
	// is the term of entry snapIndex (needed for the consistency check).
	log       []Entry
	snapIndex uint64
	snapTerm  uint64
	// installed is a snapshot received from the leader, and compacted a
	// local compaction, not yet handed out by Ready.
	installed *Snapshot
	compacted *Snapshot

	// commit is the highest index known to be committed: stored on a
	// majority, and so guaranteed to be in every future leader's log. It
	// never decreases, and committed entries are never removed.
	commit uint64
	// applied is the highest index handed out by CommittedEntries.
	applied uint64

	state  State
	leader NodeID // the leader of term, if known

	// votes records the vote responses a candidate received in this term.
	votes map[NodeID]bool

	// Leader state (paper figure 2), reset when a node becomes leader.
	//
	// next[p] is the index of the next entry to send to peer p. It starts
	// optimistic (just after the leader's last entry) and moves back each
	// time p rejects an AppendEntries.
	next map[NodeID]uint64
	// match[p] is the highest index known to be the same in p's log and
	// the leader's. It only grows. Step 3 uses it to decide commits.
	match      map[NodeID]uint64
	maxEntries int
	// snapshotWait[p] counts down the ticks before a snapshot to p may be
	// sent again; while it runs, p gets plain heartbeats instead.
	snapshotWait map[NodeID]int

	electionTick  int
	heartbeatTick int
	rand          *rand.Rand
	// electionElapsed counts ticks since the timer was last reset. A
	// follower or candidate campaigns when it reaches electionTimeout.
	electionElapsed int
	electionTimeout int
	// heartbeatElapsed counts ticks since the leader's last heartbeat.
	heartbeatElapsed int
	// On a leader: the voters that answered since quorumElapsed was last
	// reset, and whether a majority did in the previous period (Status).
	heard         map[NodeID]bool
	quorumElapsed int
	quorumActive  bool

	// msgs is the outbox, handed out by Ready.
	msgs []Message

	// Linearizable reads (ReadIndex), leader only. readSeq numbers read
	// rounds; every AppendEntries carries the latest one. waitingReads are
	// requests made before this term's first entry committed; pendingReads
	// wait for a majority to echo their round; readStates are answers not
	// yet handed out by Ready.
	readSeq      uint64
	waitingReads []uint64
	pendingReads []pendingRead
	readStates   []ReadState
	// saved is the HardState handed out by the last Ready, to detect changes.
	saved HardState
	// unsavedFrom is the lowest log index changed since the last Ready (0 if
	// none): the caller must save the log from there on.
	unsavedFrom uint64
}

// pendingRead is a read waiting for a majority to confirm leadership.
type pendingRead struct {
	id    uint64
	index uint64 // commit index when the read was accepted
	seq   uint64 // the read round that must be echoed
	acks  map[NodeID]bool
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
	random := config.Rand
	if random == nil {
		random = rand.New(rand.NewSource(int64(config.ID)))
	}
	maxEntries := config.MaxEntriesPerMessage
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntriesPerMessage
	}
	r := &Raft{
		id:            config.ID,
		snapVoters:    slices.Sorted(slices.Values(config.Peers)),
		electionTick:  config.ElectionTick,
		heartbeatTick: config.HeartbeatTick,
		rand:          random,
		maxEntries:    maxEntries,
	}
	if err := r.restore(config.Snapshot, config.HardState, config.Entries, config.Applied); err != nil {
		return nil, err
	}
	// Restart as a follower in the saved term. Leadership is never restored:
	// a leader that restarts must win a new election.
	r.becomeFollower(r.term, None)
	return r, nil
}

// restore loads saved state, checking that it is consistent.
func (r *Raft) restore(snapshot Snapshot, hardState HardState, entries []Entry, applied uint64) error {
	previousTerm := snapshot.Term
	for position, entry := range entries {
		if want := snapshot.Index + uint64(position) + 1; entry.Index != want {
			return fmt.Errorf("raft: saved entry %d has index %d, want %d", position, entry.Index, want)
		}
		if entry.Term > hardState.Term || entry.Term < previousTerm {
			return fmt.Errorf("raft: saved entry %d has term %d, out of order or after saved term %d",
				entry.Index, entry.Term, hardState.Term)
		}
		previousTerm = entry.Term
	}
	commit := max(hardState.Commit, snapshot.Index)
	last := snapshot.Index + uint64(len(entries))
	if commit > last || applied > commit || applied < snapshot.Index {
		return fmt.Errorf("raft: saved commit %d or applied %d outside the snapshot %d and log end %d",
			commit, applied, snapshot.Index, last)
	}
	r.term, r.votedFor, r.commit = hardState.Term, hardState.Vote, commit
	r.snapIndex, r.snapTerm = snapshot.Index, snapshot.Term
	r.log = slices.Clone(entries)
	r.applied = applied
	r.saved = hardState
	// Members: the snapshot's (if any, else Config.Peers), then every
	// change in the saved log.
	if len(snapshot.Voters) > 0 {
		r.snapVoters = slices.Sorted(slices.Values(snapshot.Voters))
		r.snapLearners = slices.Sorted(slices.Values(snapshot.Learners))
	}
	r.recomputeConfig()
	return nil
}

// Compact discards the log up to and including index, which the caller's
// state machine has applied and saved durably as a snapshot (the caller must
// be able to produce that snapshot for followers that need it). The next
// Ready reports it in Compacted so storage can drop those entries.
func (r *Raft) Compact(index uint64) (Snapshot, error) {
	if index <= r.snapIndex {
		return Snapshot{Index: r.snapIndex, Term: r.snapTerm}, nil
	}
	if index > r.applied {
		return Snapshot{}, fmt.Errorf("raft: cannot compact to %d past the applied index %d", index, r.applied)
	}
	term := r.termAt(index)
	r.snapVoters, r.snapLearners = r.configAt(index)
	r.log = slices.Clone(r.log[index-r.snapIndex:])
	r.snapIndex, r.snapTerm = index, term
	r.compacted = &Snapshot{Index: index, Term: term,
		Voters: slices.Clone(r.snapVoters), Learners: slices.Clone(r.snapLearners)}
	return *r.compacted, nil
}

// Status reports the node's current role, term, and known leader.
func (r *Raft) Status() Status {
	return Status{ID: r.id, State: r.state, Term: r.term, Leader: r.leader,
		Voters: slices.Clone(r.voters), Learners: slices.Clone(r.learners),
		LastIndex: r.lastIndex(), Commit: r.commit, Applied: r.applied, SnapshotIndex: r.snapIndex,
		QuorumActive: r.state == Leader && r.quorumActive}
}

// HasReady reports whether Ready would return any work.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || r.hardState() != r.saved || r.unsavedFrom != 0 || r.applied < r.commit ||
		len(r.readStates) > 0 || r.installed != nil || r.compacted != nil
}

// Ready returns the work produced since the last call and considers it
// handed off: the caller must process it as described on Ready (save, then
// send, then apply) before calling Ready again.
//
// Committed entries are handed out in log order, once each. Every node hands
// out the same entries in the same order: that is the guarantee the state
// machine relies on.
func (r *Raft) Ready() Ready {
	var rd Ready
	if hardState := r.hardState(); hardState != r.saved {
		rd.HardState, rd.HardStateChanged = hardState, true
		r.saved = hardState
	}
	if r.installed != nil {
		// A new snapshot replaces the whole stored log.
		rd.Snapshot, r.installed = r.installed, nil
		rd.Entries = slices.Clone(r.log)
		r.unsavedFrom = 0
	} else if r.unsavedFrom != 0 {
		rd.Entries = slices.Clone(r.between(r.unsavedFrom-1, r.lastIndex()))
		r.unsavedFrom = 0
	}
	rd.Compacted, r.compacted = r.compacted, nil
	rd.Messages, r.msgs = r.msgs, nil
	rd.ReadStates, r.readStates = r.readStates, nil
	if r.applied < r.commit {
		rd.CommittedEntries = slices.Clone(r.between(r.applied, r.commit))
		r.applied = r.commit
	}
	return rd
}

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.votedFor, Commit: r.commit}
}

// markUnsaved records that the log changed at index and must be saved from
// there on.
func (r *Raft) markUnsaved(index uint64) {
	if r.unsavedFrom == 0 || index < r.unsavedFrom {
		r.unsavedFrom = index
	}
}

// Propose appends data to the log as a new entry and starts replicating it.
// Only the leader accepts proposals. The returned index is where the entry
// sits in the leader's log; it is not committed yet, and it can still be
// overwritten if this leader loses its leadership before a majority has it.
func (r *Raft) Propose(data []byte) (uint64, error) {
	if r.state != Leader {
		return 0, ErrNotLeader
	}
	index := r.appendEntry(Entry{Type: EntryNormal, Data: bytes.Clone(data)})
	r.broadcastAppend()
	return index, nil
}

// appendEntry adds an entry of the current term to the leader's own log.
func (r *Raft) appendEntry(entry Entry) uint64 {
	entry.Term = r.term
	entry.Index = r.lastIndex() + 1
	r.log = append(r.log, entry)
	r.markUnsaved(entry.Index)
	if entry.Type == EntryConfChange {
		r.recomputeConfig() // a change takes effect when appended
	}
	r.match[r.id] = entry.Index
	// With a single node, the leader alone is a majority.
	r.maybeCommit()
	return entry.Index
}

// ReadIndex asks for a linearizable read, identified by id. Reading the
// leader's own copy is not enough: a leader cut off by a partition may not
// know it has been replaced, and would serve stale data. So the leader:
//
//  1. waits until an entry of its own term has committed (its no-op), so
//     its commit index is at least as new as any previous leader's;
//  2. records its commit index as the read's index;
//  3. sends a heartbeat round and waits for a majority to answer it, which
//     proves no newer leader existed when the read began.
//
// The answer arrives as a ReadState in a later Ready; the read may be served
// once the state machine has applied ReadState.Index. Only the leader
// accepts reads.
func (r *Raft) ReadIndex(id uint64) error {
	if r.state != Leader {
		return ErrNotLeader
	}
	if r.termAt(r.commit) != r.term {
		r.waitingReads = append(r.waitingReads, id)
		return nil
	}
	r.startRead(id)
	return nil
}

// startRead begins a read round for one request.
func (r *Raft) startRead(id uint64) {
	if r.quorum() == 1 {
		r.readStates = append(r.readStates, ReadState{ID: id, Index: r.commit, OK: true})
		return
	}
	r.readSeq++
	r.pendingReads = append(r.pendingReads, pendingRead{
		id: id, index: r.commit, seq: r.readSeq, acks: map[NodeID]bool{r.id: true},
	})
	r.broadcastAppend()
}

// ackReads records that peer echoed read round seq, and confirms every
// pending read that a majority has now acknowledged.
func (r *Raft) ackReads(peer NodeID, seq uint64) {
	remaining := r.pendingReads[:0]
	for _, read := range r.pendingReads {
		if read.seq <= seq && r.isVoter(peer) {
			read.acks[peer] = true
		}
		if len(read.acks) >= r.quorum() {
			r.readStates = append(r.readStates, ReadState{ID: read.id, Index: read.index, OK: true})
			continue
		}
		remaining = append(remaining, read)
	}
	r.pendingReads = remaining
}

// failReads answers every waiting read as failed, when leadership ends.
func (r *Raft) failReads() {
	for _, id := range r.waitingReads {
		r.readStates = append(r.readStates, ReadState{ID: id})
	}
	for _, read := range r.pendingReads {
		r.readStates = append(r.readStates, ReadState{ID: read.id})
	}
	r.waitingReads, r.pendingReads = nil, nil
}

// Tick advances the node's logical clock by one tick.
func (r *Raft) Tick() {
	if r.state == Leader {
		for peer, wait := range r.snapshotWait {
			if wait > 0 {
				r.snapshotWait[peer] = wait - 1
			}
		}
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTick {
			r.heartbeatElapsed = 0
			r.broadcastAppend()
		}
		r.quorumElapsed++
		if r.quorumElapsed >= r.electionTick {
			r.quorumElapsed = 0
			answered := 0
			for _, voter := range r.voters {
				if voter == r.id || r.heard[voter] {
					answered++
				}
			}
			r.quorumActive = answered >= r.quorum()
			r.heard = map[NodeID]bool{}
		}
		return
	}
	// A follower that hears nothing from a leader, or a candidate whose
	// election did not finish (for example a split vote), starts over with a
	// pre-vote. Learners and nodes not (yet) in the group never do.
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout && r.isVoter(r.id) {
		r.preCampaign()
	}
}

// Step processes one message from another node.
func (r *Raft) Step(m Message) error {
	if m.To != r.id {
		return fmt.Errorf("raft: message for node %d delivered to node %d", m.To, r.id)
	}

	// Pre-votes are about a term that does not exist yet: they must not
	// change anyone's term, so they bypass the term rules below.
	if m.Type == MsgPreVote {
		r.handlePreVote(m)
		return nil
	}
	if m.Type == MsgPreVoteResponse && m.Granted && m.Term == r.term+1 {
		r.handlePreVoteResponse(m)
		return nil
	}

	// Term rules, which apply to every message (paper figure 2, "Rules for
	// Servers"):
	switch {
	case m.Term > r.term:
		// A newer term exists: whatever our role, we are now a follower in
		// that term. Only an AppendEntries tells us who the leader is; a
		// RequestVote comes from a candidate that has not won yet.
		leader := None
		if m.Type == MsgAppendEntries || m.Type == MsgSnapshot {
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
		case MsgAppendEntries, MsgSnapshot:
			r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: false})
		}
		return nil
	}

	// From here on, m.Term == r.term.
	if r.state == Leader && m.Type == MsgAppendEntriesResponse {
		r.heard[m.From] = true
	}
	switch m.Type {
	case MsgRequestVote:
		r.handleRequestVote(m)
	case MsgRequestVoteResponse:
		r.handleRequestVoteResponse(m)
	case MsgAppendEntries:
		r.handleAppendEntries(m)
	case MsgAppendEntriesResponse:
		r.handleAppendEntriesResponse(m)
	case MsgSnapshot:
		r.handleSnapshot(m)
	case MsgPreVoteResponse:
		// A rejection, or a late grant after we already moved on: the term
		// rules above have taken whatever they needed from it.
	default:
		return fmt.Errorf("raft: unknown message type %v", m.Type)
	}
	return nil
}

// handleRequestVote decides whether to vote for a candidate in the current
// term. Two conditions (paper section 5.4.1):
//
//  1. One vote per term, first come first served; that makes it impossible
//     for two candidates to both reach a majority in the same term. Voting
//     again for the same candidate is allowed, because the candidate may
//     resend its request if the first reply was lost.
//  2. The election restriction: the candidate's log must be at least as up
//     to date as ours. A committed entry is on a majority, and a winner
//     needs votes from a majority; the two majorities share a node, which
//     refuses any candidate missing that entry. So every leader holds every
//     committed entry (Leader Completeness), and never overwrites one.
func (r *Raft) handleRequestVote(m Message) {
	grant := (r.votedFor == None || r.votedFor == m.From) &&
		r.isUpToDate(m.LastLogIndex, m.LastLogTerm) && r.isVoter(m.From)
	if grant {
		r.votedFor = m.From
		// Granting a vote resets our election timer: a candidate we just
		// voted for should get the chance to win before we start competing.
		r.resetElectionTimer()
	}
	r.send(Message{Type: MsgRequestVoteResponse, To: m.From, Granted: grant})
}

// isUpToDate reports whether a log ending at (lastIndex, lastTerm) is at
// least as up to date as ours: a later last term wins; with equal last terms,
// the longer log wins.
func (r *Raft) isUpToDate(lastIndex, lastTerm uint64) bool {
	ourTerm := r.termAt(r.lastIndex())
	return lastTerm > ourTerm || (lastTerm == ourTerm && lastIndex >= r.lastIndex())
}

// handleRequestVoteResponse counts votes and makes the candidate leader once
// a majority of the group (including itself) has voted for it.
func (r *Raft) handleRequestVoteResponse(m Message) {
	if r.state != Candidate {
		return // a late response after we already won or stepped down
	}
	r.votes[m.From] = m.Granted
	granted := 0
	for id, vote := range r.votes {
		if vote && r.isVoter(id) {
			granted++
		}
	}
	if granted >= r.quorum() {
		r.becomeLeader()
	}
}

// handleAppendEntries handles an AppendEntries from the leader of the
// current term: it accepts the entries only if its log holds the entry just
// before them (PrevLogIndex, PrevLogTerm). This consistency check, applied
// to every request, keeps the Log Matching property (paper figure 3): if two
// logs hold an entry with the same index and term, they are identical up to
// and including that entry.
func (r *Raft) handleAppendEntries(m Message) {
	switch r.state {
	case Leader:
		// Two leaders in one term would mean two candidates each got a
		// majority of votes in that term, which one-vote-per-term rules out.
		panic(fmt.Sprintf("raft: node %d is leader of term %d and received AppendEntries from node %d in the same term",
			r.id, r.term, m.From))
	case Candidate, PreCandidate:
		// Another candidate won this term's election; accept it.
		r.becomeFollower(r.term, m.From)
	default:
		r.leader = m.From
		r.resetElectionTimer()
	}

	// Entries up to our compaction point are committed, so they equal the
	// leader's (Leader Completeness): skip them and check from there.
	if m.PrevLogIndex < r.snapIndex {
		skip := min(r.snapIndex-m.PrevLogIndex, uint64(len(m.Entries)))
		m.Entries = m.Entries[skip:]
		m.PrevLogIndex, m.PrevLogTerm = r.snapIndex, r.snapTerm
	}

	// Consistency check: do we hold the entry just before the new ones?
	if m.PrevLogIndex > r.lastIndex() {
		// Our log is too short: tell the leader where it ends.
		r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, PrevLogIndex: m.PrevLogIndex,
			ConflictTerm: 0, ConflictIndex: r.lastIndex() + 1, ReadSeq: m.ReadSeq})
		return
	}
	if term := r.termAt(m.PrevLogIndex); term != m.PrevLogTerm {
		// We hold a different entry there. Report its term and where that
		// term starts in our log, so the leader can skip the whole term.
		first := m.PrevLogIndex
		for first > r.snapIndex+1 && r.termAt(first-1) == term {
			first--
		}
		r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, PrevLogIndex: m.PrevLogIndex,
			ConflictTerm: term, ConflictIndex: first, ReadSeq: m.ReadSeq})
		return
	}

	// Append, keeping what already matches. An entry we already hold with
	// the same term is the same entry (Log Matching), so we skip it; only a
	// different term means our entry, and everything after it, is wrong. We
	// must not truncate on a match: a delayed, older AppendEntries carrying
	// fewer entries would otherwise erase entries a newer one added.
	for index, entry := range m.Entries {
		if entry.Index <= r.lastIndex() {
			if r.termAt(entry.Index) == entry.Term {
				continue
			}
			r.log = r.log[:entry.Index-1-r.snapIndex] // drop the conflicting suffix
		}
		r.log = append(r.log, m.Entries[index:]...)
		r.markUnsaved(entry.Index)
		// The latest change in the log, committed or not, is in effect; a
		// truncated change is undone.
		r.recomputeConfig()
		break
	}
	matched := m.PrevLogIndex + uint64(len(m.Entries))
	// Learn the leader's commit index, but only up to what this request
	// proved matches the leader: entries past it may be stale leftovers.
	if newCommit := min(m.Commit, matched); newCommit > r.commit {
		r.commit = newCommit
	}
	r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: true, MatchIndex: matched, ReadSeq: m.ReadSeq})
}

// handleSnapshot installs a snapshot from the leader of the current term.
func (r *Raft) handleSnapshot(m Message) {
	switch r.state {
	case Leader:
		panic(fmt.Sprintf("raft: node %d is leader of term %d and received a snapshot from node %d in the same term",
			r.id, r.term, m.From))
	case Candidate, PreCandidate:
		r.becomeFollower(r.term, m.From)
	default:
		r.leader = m.From
		r.resetElectionTimer()
	}
	snapshot := m.Snapshot
	if snapshot != nil && len(snapshot.Voters) == 0 {
		panic(fmt.Sprintf("raft: node %d received a snapshot at %d without its members", r.id, snapshot.Index))
	}
	if snapshot == nil || snapshot.Index <= r.commit {
		// We already have (at least) this much committed: nothing to do.
		r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: true, MatchIndex: r.commit})
		return
	}
	if snapshot.Index <= r.lastIndex() && r.termAt(snapshot.Index) == snapshot.Term {
		// Our log continues past the snapshot and agrees at its end: keep
		// the entries after it.
		r.log = slices.Clone(r.log[snapshot.Index-r.snapIndex:])
	} else {
		r.log = nil
	}
	r.snapIndex, r.snapTerm = snapshot.Index, snapshot.Term
	r.commit = max(r.commit, snapshot.Index)
	r.applied = snapshot.Index // the state machine is restored from the snapshot
	if len(snapshot.Voters) > 0 {
		r.snapVoters = slices.Sorted(slices.Values(snapshot.Voters))
		r.snapLearners = slices.Sorted(slices.Values(snapshot.Learners))
	}
	r.recomputeConfig()
	installed := *snapshot
	r.installed = &installed
	r.compacted = nil
	r.send(Message{Type: MsgAppendEntriesResponse, To: m.From, Success: true, MatchIndex: snapshot.Index})
}

// handleAppendEntriesResponse updates the leader's view of a follower's log.
func (r *Raft) handleAppendEntriesResponse(m Message) {
	if r.state != Leader {
		return // a late response after we stepped down
	}
	peer := m.From
	// Any response of this term, accepting or not, shows the peer still
	// follows us: it counts toward confirming reads.
	if m.ReadSeq > 0 && len(r.pendingReads) > 0 {
		r.ackReads(peer, m.ReadSeq)
	}
	if m.Success {
		// Responses can arrive out of order: only ever move forward.
		r.match[peer] = max(r.match[peer], m.MatchIndex)
		r.next[peer] = max(r.next[peer], m.MatchIndex+1)
		if r.match[peer] >= r.snapIndex {
			delete(r.snapshotWait, peer) // a snapshot sent to it has landed
		}
		// A learner that has caught up with the commit index is promoted to
		// voter automatically, when no other change is in progress.
		if r.isLearner(peer) && r.match[peer] >= r.commit && r.pendingConfIndex <= r.commit {
			_, _ = r.ProposeConfChange(ConfChange{Type: ConfAddVoter, Node: peer})
		}
		if r.maybeCommit() {
			// Tell followers right away instead of at the next heartbeat.
			r.broadcastAppend()
		} else if r.next[peer] <= r.lastIndex() && r.snapshotWait[peer] == 0 {
			r.sendAppend(peer) // more to send (the batch was capped)
		}
		return
	}
	if m.PrevLogIndex != r.next[peer]-1 {
		return // a rejection of an older request; we already moved on
	}
	// Fast backtracking: instead of stepping back one entry per round trip,
	// skip the follower's whole conflicting term. If we also have entries of
	// that term, our last one of them is a likely match point; if not, none
	// of the follower's entries of that term can match ours.
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		if last := r.lastIndexOfTerm(m.ConflictTerm); last != 0 {
			next = last + 1
		}
	} else if m.ConflictIndex <= r.match[peer] {
		// The follower's log ends before entries we knew it had: it lost
		// them (its state was deleted and it came back empty under the
		// same ID). Stop trusting the old match index, or we could never
		// back up past it. Lowering match is always safe: commit never
		// moves back, and at worst we resend entries it already has.
		r.match[peer] = m.ConflictIndex - 1
	}
	// Always move back by at least one, but never behind a known match.
	r.next[peer] = max(min(next, r.next[peer]-1), r.match[peer]+1)
	r.sendAppend(peer)
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, if that entry is from the current term, and reports whether it
// moved. The term condition (paper section 5.4.2, figure 8): an entry from an
// earlier term can be on a majority and still be overwritten by a later
// leader, so counting replicas is only safe for the current term's entries.
// Once one of those commits, every entry before it is committed too, because
// logs that match at an entry match everywhere before it.
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.voters))
	for _, peer := range r.voters {
		matches = append(matches, r.match[peer])
	}
	// Sorted from highest to lowest, the quorum-th value is stored on a
	// majority: quorum nodes have at least that index.
	slices.Sort(matches)
	slices.Reverse(matches)
	candidate := matches[r.quorum()-1]
	if candidate <= r.commit || r.termAt(candidate) != r.term {
		return false
	}
	r.commit = candidate
	defer r.checkRemovedLeader()
	// The first commit of our term: reads waiting for it can start.
	if waiting := r.waitingReads; len(waiting) > 0 {
		r.waitingReads = nil
		for _, id := range waiting {
			r.startRead(id)
		}
	}
	return true
}

// preCampaign starts a pre-vote: ask every node whether it would vote for
// us in the next term, without changing our term. Only if a majority says
// yes does a real election follow. A node cut off by a partition therefore
// never raises its term, and cannot disrupt the cluster when it returns.
func (r *Raft) preCampaign() {
	r.failReads()
	r.state = PreCandidate
	r.leader = None
	r.votes = map[NodeID]bool{r.id: true}
	r.resetElectionTimer()
	if r.quorum() == 1 {
		r.campaign()
		return
	}
	for _, peer := range r.voters {
		if peer != r.id {
			r.sendWithTerm(Message{Type: MsgPreVote, To: peer,
				LastLogIndex: r.lastIndex(), LastLogTerm: r.termAt(r.lastIndex())}, r.term+1)
		}
	}
}

// handlePreVote says whether we would vote for the sender in term m.Term:
// the term must be newer than ours, its log at least as up to date, and we
// must not have heard from a live leader within the minimum election
// timeout (leader stickiness: a working leader is not replaced). Nothing
// about our own state changes.
func (r *Raft) handlePreVote(m Message) {
	heardFromLeader := r.state == Leader || (r.leader != None && r.electionElapsed < r.electionTick)
	if m.Term > r.term && !heardFromLeader && r.isUpToDate(m.LastLogIndex, m.LastLogTerm) && r.isVoter(m.From) {
		r.sendWithTerm(Message{Type: MsgPreVoteResponse, To: m.From, Granted: true}, m.Term)
		return
	}
	r.send(Message{Type: MsgPreVoteResponse, To: m.From, Granted: false})
}

// handlePreVoteResponse counts pre-votes; a majority starts the real
// election.
func (r *Raft) handlePreVoteResponse(m Message) {
	if r.state != PreCandidate {
		return
	}
	r.votes[m.From] = true
	granted := 0
	for id := range r.votes {
		if r.isVoter(id) {
			granted++
		}
	}
	if granted >= r.quorum() {
		r.campaign()
	}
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
	for _, peer := range r.voters {
		if peer != r.id {
			r.send(Message{Type: MsgRequestVote, To: peer,
				LastLogIndex: r.lastIndex(), LastLogTerm: r.termAt(r.lastIndex())})
		}
	}
}

func (r *Raft) becomeFollower(term uint64, leader NodeID) {
	r.failReads()
	if term > r.term {
		r.term = term
		r.votedFor = None // a new term starts with no vote cast
	}
	r.state = Follower
	r.leader = leader
	r.votes = nil
	r.next, r.match = nil, nil
	r.resetElectionTimer()
}

func (r *Raft) becomeCandidate() {
	r.failReads()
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
	// A majority just voted for us.
	r.heard, r.quorumElapsed, r.quorumActive = map[NodeID]bool{}, 0, true
	// Start optimistic: assume every follower's log matches ours, and let
	// rejections move next back until it finds the real match point.
	r.next = make(map[NodeID]uint64)
	r.match = make(map[NodeID]uint64)
	r.snapshotWait = make(map[NodeID]int)
	for _, peer := range r.members() {
		r.next[peer] = r.lastIndex() + 1
		r.match[peer] = 0
	}
	r.match[r.id] = r.lastIndex()
	// Any change in our log that is not applied yet may still commit:
	// wait for it before allowing another.
	r.pendingConfIndex = r.lastIndex()
	// Append a no-op entry of our own term. Entries from earlier terms can
	// only commit once an entry of the current term commits (see
	// maybeCommit), so without it they could wait until a client writes. It
	// also replaces any stale entries past our log on followers.
	r.appendEntry(Entry{Type: EntryNoop})
	// Announce the win right away, so other candidates of this term step
	// down and followers reset their timers.
	r.broadcastAppend()
}

// broadcastAppend sends every follower an AppendEntries with the entries it
// is missing, or none (a heartbeat) if it is up to date.
func (r *Raft) broadcastAppend() {
	if r.state != Leader {
		return // for example a leader that just stepped down after removing itself
	}
	for _, peer := range r.members() {
		if peer != r.id {
			r.sendAppend(peer)
		}
	}
}

// sendAppend sends peer the entries from next[peer] on, at most maxEntries
// of them, after the entry at next[peer]-1. Until the peer confirms them,
// later heartbeats resend them: a simple form of retry that also covers
// lost messages. (A smarter flow control, sending each entry once while
// a follower keeps up, is a runtime optimization for later.)
func (r *Raft) sendAppend(peer NodeID) {
	prev := r.next[peer] - 1
	if prev < r.snapIndex {
		// The peer needs entries we compacted away: send the snapshot, at
		// most once per election timeout, and plain heartbeats meanwhile
		// (PrevLogIndex 0 always matches, so they only confirm leadership).
		if r.snapshotWait[peer] > 0 {
			r.send(Message{Type: MsgAppendEntries, To: peer, ReadSeq: r.readSeq})
			return
		}
		r.snapshotWait[peer] = r.electionTick
		r.send(Message{Type: MsgSnapshot, To: peer, Snapshot: &Snapshot{Index: r.snapIndex, Term: r.snapTerm}})
		return
	}
	end := min(r.lastIndex(), prev+uint64(r.maxEntries))
	r.send(Message{
		Type:         MsgAppendEntries,
		To:           peer,
		PrevLogIndex: prev,
		PrevLogTerm:  r.termAt(prev),
		// Copy: the message must not share memory with our log, which can
		// later be truncated and overwritten if we become a follower.
		Entries: slices.Clone(r.between(prev, end)),
		Commit:  r.commit,
		ReadSeq: r.readSeq,
	})
}

// lastIndex is the index of the last entry, or 0 for an empty log.
func (r *Raft) lastIndex() uint64 {
	return r.snapIndex + uint64(len(r.log))
}

// between returns the entries with prev < index <= end (shared memory).
func (r *Raft) between(prev, end uint64) []Entry {
	return r.log[prev-r.snapIndex : end-r.snapIndex]
}

// termAt is the term of the entry at index, or 0 for index 0 (the empty
// prefix before the first entry) and for indexes past the end.
func (r *Raft) termAt(index uint64) uint64 {
	switch {
	case index == r.snapIndex:
		return r.snapTerm
	case index < r.snapIndex || index > r.lastIndex():
		return 0 // compacted away, or past the end
	}
	return r.log[index-r.snapIndex-1].Term
}

// lastIndexOfTerm is the index of the last entry with the given term, or 0.
func (r *Raft) lastIndexOfTerm(term uint64) uint64 {
	for index := r.lastIndex(); index > r.snapIndex; index-- {
		switch entryTerm := r.termAt(index); {
		case entryTerm == term:
			return index
		case entryTerm < term:
			return 0 // terms only grow along the log
		}
	}
	return 0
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
	return len(r.voters)/2 + 1
}

// send queues a message, stamping it with this node's ID and current term.
func (r *Raft) send(m Message) {
	r.sendWithTerm(m, r.term)
}

// sendWithTerm queues a message with an explicit term (pre-votes carry the
// next term).
func (r *Raft) sendWithTerm(m Message, term uint64) {
	m.From = r.id
	m.Term = term
	r.msgs = append(r.msgs, m)
}
