package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// ConfChangeType says how a membership change modifies the group.
type ConfChangeType uint8

const (
	// ConfAddLearner adds a node that receives the log but does not vote
	// and does not count toward commit, so a new, empty node cannot stall
	// the group while it catches up.
	ConfAddLearner ConfChangeType = iota + 1
	// ConfAddVoter makes a node (usually a caught-up learner) a voter.
	ConfAddVoter
	// ConfRemove removes a voter or learner.
	ConfRemove
)

func (t ConfChangeType) String() string {
	switch t {
	case ConfAddLearner:
		return "add-learner"
	case ConfAddVoter:
		return "add-voter"
	case ConfRemove:
		return "remove"
	default:
		return fmt.Sprintf("ConfChangeType(%d)", int(t))
	}
}

// ConfChange is one membership change, carried by an EntryConfChange entry.
// Context is opaque to Raft; the runtime uses it for the node's addresses.
type ConfChange struct {
	Type    ConfChangeType
	Node    NodeID
	Context []byte
}

var (
	// ErrConfChangePending is returned while an earlier membership change
	// is not applied yet: changes go one at a time, which keeps the old and
	// new majorities overlapping.
	ErrConfChangePending = errors.New("raft: a membership change is already in progress")
	// ErrConfChangeNotReady is returned before the leader has committed an
	// entry of its own term (its no-op); see ProposeConfChange.
	ErrConfChangeNotReady = errors.New("raft: leader has not committed an entry in its term yet")
)

// Encode serializes a change: type u8 | node u64 | context length u32 | context.
func (c ConfChange) Encode() []byte {
	out := []byte{byte(c.Type)}
	out = binary.BigEndian.AppendUint64(out, uint64(c.Node))
	out = binary.BigEndian.AppendUint32(out, uint32(len(c.Context)))
	return append(out, c.Context...)
}

// DecodeConfChange parses what Encode wrote.
func DecodeConfChange(data []byte) (ConfChange, error) {
	if len(data) < 13 {
		return ConfChange{}, errors.New("raft: short conf change")
	}
	change := ConfChange{Type: ConfChangeType(data[0]), Node: NodeID(binary.BigEndian.Uint64(data[1:9]))}
	length := binary.BigEndian.Uint32(data[9:13])
	if uint64(len(data)-13) != uint64(length) {
		return ConfChange{}, errors.New("raft: bad conf change length")
	}
	if length > 0 {
		change.Context = append([]byte(nil), data[13:]...)
	}
	return change, nil
}

// ProposeConfChange appends a membership change. Every node uses the
// latest configuration in its log, committed or not (Raft dissertation,
// section 4.1): the change takes effect as soon as the entry is appended,
// and is undone if the entry is truncated away. Changes go one at a time:
// a new one is accepted only once the previous one is committed, so any two
// configurations in use differ by at most one node and their majorities
// overlap. The leader must also have committed an entry of its own term
// (its no-op) first; otherwise a change left uncommitted by a previous
// leader could combine with this one into two changes at once (the
// single-server change bug described by Ongaro, fixed this way).
func (r *Raft) ProposeConfChange(change ConfChange) (uint64, error) {
	if r.state != Leader {
		return 0, ErrNotLeader
	}
	if r.termAt(r.commit) != r.term {
		return 0, ErrConfChangeNotReady
	}
	if r.pendingConfIndex > r.commit {
		return 0, ErrConfChangePending
	}
	if change.Node == None {
		return 0, errors.New("raft: conf change for node None")
	}
	switch change.Type {
	case ConfAddLearner:
		if r.isMember(change.Node) {
			return 0, fmt.Errorf("raft: node %d is already a member", change.Node)
		}
	case ConfAddVoter:
		if r.isVoter(change.Node) {
			return 0, fmt.Errorf("raft: node %d is already a voter", change.Node)
		}
	case ConfRemove:
		if !r.isMember(change.Node) {
			return 0, fmt.Errorf("raft: node %d is not a member", change.Node)
		}
		if r.isVoter(change.Node) && len(r.voters) == 1 {
			return 0, errors.New("raft: cannot remove the last voter")
		}
	default:
		return 0, fmt.Errorf("raft: unknown conf change type %v", change.Type)
	}
	index := r.appendEntry(Entry{Type: EntryConfChange, Data: change.Encode()})
	r.pendingConfIndex = index
	r.broadcastAppend()
	return index, nil
}

// applyChange returns the member lists after one change.
func applyChange(voters, learners []NodeID, change ConfChange) ([]NodeID, []NodeID) {
	voters = slices.DeleteFunc(slices.Clone(voters), func(id NodeID) bool { return id == change.Node })
	learners = slices.DeleteFunc(slices.Clone(learners), func(id NodeID) bool { return id == change.Node })
	switch change.Type {
	case ConfAddLearner:
		learners = insertSorted(learners, change.Node)
	case ConfAddVoter:
		voters = insertSorted(voters, change.Node)
	}
	return voters, learners
}

// configAt returns the members as of index, starting from the members at
// the compaction point and applying every change entry up to index.
func (r *Raft) configAt(index uint64) ([]NodeID, []NodeID) {
	voters, learners := r.snapVoters, r.snapLearners
	for _, entry := range r.between(r.snapIndex, min(index, r.lastIndex())) {
		if entry.Type == EntryConfChange {
			if change, err := DecodeConfChange(entry.Data); err == nil {
				voters, learners = applyChange(voters, learners, change)
			}
		}
	}
	return slices.Clone(voters), slices.Clone(learners)
}

// recomputeConfig sets the current members from the log (the latest change
// in it, committed or not) after the log changed.
func (r *Raft) recomputeConfig() {
	r.voters, r.learners = r.configAt(r.lastIndex())
	if r.state != Leader {
		return
	}
	for _, id := range r.members() {
		if _, known := r.next[id]; !known {
			r.next[id] = r.lastIndex() + 1
			r.match[id] = 0
		}
	}
	for id := range r.next {
		if !r.isMember(id) && id != r.id {
			delete(r.next, id)
			delete(r.match, id)
			delete(r.snapshotWait, id)
		}
	}
}

// checkRemovedLeader makes a leader that removed itself step down once that
// change has committed; until then it keeps replicating without counting
// itself toward the majority.
func (r *Raft) checkRemovedLeader() {
	if r.state == Leader && !r.isVoter(r.id) && r.commit >= r.pendingConfIndex {
		r.becomeFollower(r.term, None)
	}
}

func insertSorted(ids []NodeID, id NodeID) []NodeID {
	position, found := slices.BinarySearch(ids, id)
	if found {
		return ids
	}
	return slices.Insert(ids, position, id)
}

func (r *Raft) isVoter(id NodeID) bool {
	_, found := slices.BinarySearch(r.voters, id)
	return found
}

func (r *Raft) isLearner(id NodeID) bool {
	_, found := slices.BinarySearch(r.learners, id)
	return found
}

func (r *Raft) isMember(id NodeID) bool {
	return r.isVoter(id) || r.isLearner(id)
}

// members lists voters and learners: everyone the leader replicates to.
func (r *Raft) members() []NodeID {
	return append(slices.Clone(r.voters), r.learners...)
}
