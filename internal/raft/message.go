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
	// MsgAppendEntries is sent by the leader. In step 1 it carries no log
	// entries and serves only as a heartbeat: "I am the leader of this term".
	MsgAppendEntries
	// MsgAppendEntriesResponse answers MsgAppendEntries.
	MsgAppendEntriesResponse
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
	default:
		return fmt.Sprintf("MessageType(%d)", int(t))
	}
}

// Message is one RPC request or response between two nodes. Every message
// carries the sender's current term: that is how nodes learn that a newer
// term (and possibly a newer leader) exists.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	Term uint64

	// Granted is set in a MsgRequestVoteResponse that gives the vote.
	Granted bool
	// Success is set in a MsgAppendEntriesResponse that accepts the request.
	Success bool
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d→%d term=%d granted=%t success=%t",
		m.Type, m.From, m.To, m.Term, m.Granted, m.Success)
}
