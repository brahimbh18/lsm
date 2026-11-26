package raft

import "fmt"

// NodeID identifies a node in a Raft group. The zero value, None, means
// "no node": for example no vote cast yet, or no known leader.
type NodeID uint64

// None is the absent NodeID.
const None NodeID = 0

// MessageType says which RPC a Message carries. Raft needs only two RPCs:
// RequestVote (used during elections) and AppendEntries (used by the leader
// to replicate log entries, and with no entries as a heartbeat).
type MessageType int

const (
	// MsgRequestVote is sent by a candidate asking for a node's vote.
	MsgRequestVote MessageType = iota + 1
	// MsgRequestVoteResponse answers MsgRequestVote; Granted says whether
	// the vote was given.
	MsgRequestVoteResponse
	// MsgAppendEntries is sent by the leader to replicate log entries. With
	// no entries it is also the heartbeat: "I am the leader of this term".
	MsgAppendEntries
	// MsgAppendEntriesResponse answers MsgAppendEntries and MsgSnapshot.
	MsgAppendEntriesResponse
	// MsgSnapshot is sent by the leader to a follower that needs entries the
	// leader has already compacted away: it carries the state machine's
	// snapshot instead (InstallSnapshot in the paper).
	MsgSnapshot
	// MsgPreVote asks "would you vote for me in term Term?" without anyone
	// changing term (PreVote, dissertation section 9.6). Term is the
	// sender's current term + 1.
	MsgPreVote
	// MsgPreVoteResponse answers MsgPreVote; Granted says yes.
	MsgPreVoteResponse
)

func (t MessageType) String() string {
	switch t {
	case MsgRequestVote:
		return "RequestVote"
	case MsgRequestVoteResponse:
		return "RequestVoteResponse"
	case MsgAppendEntries:
		return "AppendEntries"
	case MsgAppendEntriesResponse:
		return "AppendEntriesResponse"
	case MsgSnapshot:
		return "Snapshot"
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResponse:
		return "PreVoteResponse"
	default:
		return fmt.Sprintf("MessageType(%d)", int(t))
	}
}

// EntryType distinguishes client commands from entries Raft adds itself.
type EntryType int

const (
	// EntryNormal carries a command proposed by a client in Data.
	EntryNormal EntryType = iota
	// EntryNoop is the empty entry a new leader appends at the start of its
	// term. The state machine must skip it (but still count it as applied).
	EntryNoop
	// EntryConfChange carries an encoded ConfChange. Raft applies it itself;
	// the state machine skips it (but counts it as applied).
	EntryConfChange
)

// Entry is one record in the replicated log. Index starts at 1 and has no
// gaps; Term is the leader's term when the entry was created. An entry is
// identified by (Index, Term): two logs holding an entry with the same
// index and term hold the same entry.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// Snapshot describes the state machine as of Index: everything up to and
// including entry Index (of term Term) is applied in it. Data is the
// encoded state machine; it is empty where only the position matters (the
// core keeps no snapshot data; the runtime attaches it when sending).
type Snapshot struct {
	Index uint64
	Term  uint64
	// Voters and Learners are the group's members as of Index (the log
	// entries that changed them may be compacted away).
	Voters   []NodeID
	Learners []NodeID
	Data     []byte
}

// Message is one RPC request or response between two nodes. Every message
// carries the sender's current term: that is how nodes learn that a newer
// term (and possibly a newer leader) exists.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	Term uint64

	// LastLogIndex and LastLogTerm, in a MsgRequestVote, describe the end of
	// the candidate's log, so voters can refuse a candidate missing entries
	// they have.
	LastLogIndex uint64
	LastLogTerm  uint64
	// Granted is set in a MsgRequestVoteResponse that gives the vote.
	Granted bool

	// PrevLogIndex and PrevLogTerm identify the entry just before Entries in
	// a MsgAppendEntries: the follower accepts Entries only if its log holds
	// an entry with this index and term. In a rejecting response,
	// PrevLogIndex echoes the request's, so the leader can ignore stale ones.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	// Entries are the log entries to append (none for a pure heartbeat).
	Entries []Entry
	// Commit, in a MsgAppendEntries, is the leader's commit index.
	Commit uint64
	// Snapshot, in a MsgSnapshot, is the snapshot to install.
	Snapshot *Snapshot
	// ReadSeq, in a MsgAppendEntries, is the leader's latest read round
	// (see Raft.ReadIndex); a MsgAppendEntriesResponse echoes it. A majority
	// echoing a round proves the sender was still leader when it began.
	ReadSeq uint64

	// Success is set in a MsgAppendEntriesResponse that accepts the request.
	Success bool
	// MatchIndex, in a successful response, is the last index the follower
	// now knows to match the leader's log: PrevLogIndex + len(Entries).
	MatchIndex uint64
	// ConflictTerm and ConflictIndex, in a rejecting response, help the
	// leader skip back quickly. If the follower's log is too short,
	// ConflictTerm is 0 and ConflictIndex is its last index + 1. Otherwise
	// ConflictTerm is the term of its entry at PrevLogIndex and
	// ConflictIndex is the first index of that term in its log.
	ConflictTerm  uint64
	ConflictIndex uint64
}

func (m Message) String() string {
	switch m.Type {
	case MsgRequestVote, MsgPreVote:
		return fmt.Sprintf("%s %d→%d term=%d last=(%d,%d)", m.Type, m.From, m.To, m.Term, m.LastLogIndex, m.LastLogTerm)
	case MsgRequestVoteResponse, MsgPreVoteResponse:
		return fmt.Sprintf("%s %d→%d term=%d granted=%t", m.Type, m.From, m.To, m.Term, m.Granted)
	case MsgAppendEntries:
		return fmt.Sprintf("%s %d→%d term=%d prev=(%d,%d) entries=%d commit=%d",
			m.Type, m.From, m.To, m.Term, m.PrevLogIndex, m.PrevLogTerm, len(m.Entries), m.Commit)
	case MsgSnapshot:
		return fmt.Sprintf("%s %d→%d term=%d snapshot=(%d,%d) bytes=%d", m.Type, m.From, m.To, m.Term,
			m.Snapshot.Index, m.Snapshot.Term, len(m.Snapshot.Data))
	case MsgAppendEntriesResponse:
		if m.Success {
			return fmt.Sprintf("%s %d→%d term=%d success match=%d", m.Type, m.From, m.To, m.Term, m.MatchIndex)
		}
		return fmt.Sprintf("%s %d→%d term=%d reject prev=%d conflict=(%d,%d)",
			m.Type, m.From, m.To, m.Term, m.PrevLogIndex, m.ConflictIndex, m.ConflictTerm)
	default:
		return fmt.Sprintf("%s %d→%d term=%d", m.Type, m.From, m.To, m.Term)
	}
}
