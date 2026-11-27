package kv

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"lsm/internal/raft"
	"lsm/internal/raftnode"
)

// DefaultTimeout bounds one client operation.
const DefaultTimeout = 5 * time.Second

// Store serves client operations on a replicated group: writes go through
// the Raft log, reads use ReadBarrier, so every operation is linearizable.
// On a follower it answers with a redirect to the leader. It implements
// server.Store.
type Store struct {
	node    *raftnode.Node
	machine *Machine
	// clientAddr returns the address clients reach a node at, for
	// redirects; membership changes update it.
	clientAddr func(raft.NodeID) (string, bool)
	// publicAddr returns the address clients outside the nodes' network
	// reach a node at (nil: clientAddr).
	publicAddr func(raft.NodeID) (string, bool)
	timeout    time.Duration
}

// NewStore returns a Store for one node.
func NewStore(node *raftnode.Node, machine *Machine, clientAddr func(raft.NodeID) (string, bool)) *Store {
	return &Store{node: node, machine: machine, clientAddr: clientAddr, timeout: DefaultTimeout}
}

// SetPublicAddr sets where clients outside the nodes' network reach each
// node (for their redirects); without it they get the client address.
func (s *Store) SetPublicAddr(publicAddr func(raft.NodeID) (string, bool)) {
	s.publicAddr = publicAddr
}

func (s *Store) public(id raft.NodeID) (string, bool) {
	if s.publicAddr != nil {
		return s.publicAddr(id)
	}
	return s.clientAddr(id)
}

// MemberContext is the Context of a membership change: the new node's Raft
// and client addresses.
func MemberContext(raftAddr, clientAddr, publicAddr string) []byte {
	context := raftAddr + "\n" + clientAddr
	if publicAddr != "" {
		context += "\n" + publicAddr
	}
	return []byte(context)
}

// ParseMemberContext splits what MemberContext joined. publicAddr is empty
// if none was given.
func ParseMemberContext(context []byte) (raftAddr, clientAddr, publicAddr string, ok bool) {
	parts := strings.Split(string(context), "\n")
	if len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] == "" {
		return "", "", "", false
	}
	if len(parts) == 3 {
		publicAddr = parts[2]
	}
	return parts[0], parts[1], publicAddr, true
}

// AddNode adds a node as a learner; the leader promotes it to voter once it
// has caught up.
func (s *Store) AddNode(id uint64, raftAddr, clientAddr, publicAddr string) error {
	return s.changeMembers(raft.ConfChange{Type: raft.ConfAddLearner, Node: raft.NodeID(id),
		Context: MemberContext(raftAddr, clientAddr, publicAddr)})
}

// RemoveNode removes a node from the group.
func (s *Store) RemoveNode(id uint64) error {
	return s.changeMembers(raft.ConfChange{Type: raft.ConfRemove, Node: raft.NodeID(id)})
}

func (s *Store) changeMembers(change raft.ConfChange) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	err := s.node.ProposeConfChange(ctx, change)
	if errors.Is(err, raft.ErrConfChangePending) || errors.Is(err, raft.ErrConfChangeNotReady) {
		return clientError("TRYAGAIN " + err.Error())
	}
	if err != nil && !errors.As(err, new(*raftnode.NotLeaderError)) && !errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, raftnode.ErrProposalDropped) && !errors.Is(err, raftnode.ErrStopped) {
		return clientError("ERR " + err.Error())
	}
	return s.translate(err)
}

// Members describes the group as this node sees it: one "id role address"
// line per member.
func (s *Store) Members() string {
	status := s.node.Status()
	var out strings.Builder
	for _, group := range []struct {
		role string
		ids  []raft.NodeID
	}{{"voter", status.Voters}, {"learner", status.Learners}} {
		for _, id := range group.ids {
			addr, _ := s.public(id)
			role := group.role
			if id == status.Leader {
				role = "leader"
			}
			fmt.Fprintf(&out, "%d %s %s\r\n", id, role, addr)
		}
	}
	return out.String()
}

// Put writes value under key once a majority has the write.
func (s *Store) Put(key, value []byte) error {
	return s.propose(Command{Ops: []Op{{Key: key, Value: value}}})
}

// Delete removes key once a majority has the delete.
func (s *Store) Delete(key []byte) error {
	return s.propose(Command{Ops: []Op{{Key: key, Delete: true}}})
}

// Get returns the value of key as of now: it sees every write that
// completed before the call.
func (s *Store) Get(key []byte) ([]byte, bool, error) {
	if bytes.HasPrefix(key, []byte(ReservedPrefix)) {
		return nil, false, clientError("ERR keys starting with \\x00raft/ are reserved")
	}
	if !s.machine.InRange(key) {
		return nil, false, errMoved
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.node.ReadBarrier(ctx); err != nil {
		return nil, false, s.translate(err)
	}
	if !s.machine.InRange(key) {
		return nil, false, errMoved // split while we waited
	}
	return s.machine.Get(key)
}

// errMoved means a split moved the key to another shard after the client's
// routing decision; the shard map catches up shortly.
var errMoved = clientError("TRYAGAIN the key moved to another shard; retry")

func (s *Store) propose(command Command) error {
	for _, op := range command.Ops {
		if bytes.HasPrefix(op.Key, []byte(ReservedPrefix)) {
			return clientError("ERR keys starting with \\x00raft/ are reserved")
		}
		if !s.machine.InRange(op.Key) {
			return errMoved
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	index, err := s.node.ProposeIndex(ctx, command.Encode())
	if err == nil && s.machine.Rejected(index) {
		// A split committed before this write: it was not applied here.
		return errMoved
	}
	return s.translate(err)
}

// Info describes the shard as of now (leader only): range, key count, a
// middle key, members, and the last split. Fields are "name:value" lines.
func (s *Store) Info() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.node.ReadBarrier(ctx); err != nil {
		return "", s.translate(err)
	}
	start, end := s.machine.Range()
	keys, middle, err := s.machine.Stats()
	if err != nil {
		return "", err
	}
	child, splitKey, err := s.machine.LastSplit()
	if err != nil {
		return "", err
	}
	status := s.node.Status()
	hexOrNil := func(b []byte) string {
		if b == nil {
			return "-"
		}
		return hex.EncodeToString(b)
	}
	return fmt.Sprintf("start:%s\r\nend:%s\r\nkeys:%d\r\nmiddle:%s\r\nvoters:%s\r\nlearners:%s\r\n"+
		"split_child:%d\r\nsplit_key:%s\r\n",
		hex.EncodeToString(start), hexOrNil(end), keys, hexOrNil(middle),
		joinIDs(status.Voters), joinIDs(status.Learners), child, hexOrNil(splitKey)), nil
}

// Split proposes splitting the shard at key into a new group child whose
// initial voters are peers, and returns once applied here.
func (s *Store) Split(key []byte, child uint64, peers []raft.NodeID) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	command := Command{Ops: []Op{{Key: key, Split: &Split{Child: child, Peers: peers}}}}
	return s.translate(s.node.Propose(ctx, command.Encode()))
}

// ShardMembers reports the group's members as its leader sees them
// ("voters:…", "learners:…", "leader:…"). On a follower it redirects.
func (s *Store) ShardMembers() (string, error) {
	status := s.node.Status()
	if status.State != raft.Leader {
		return "", s.translate(&raftnode.NotLeaderError{Leader: status.Leader})
	}
	return fmt.Sprintf("voters:%s\r\nlearners:%s\r\nleader:%d\r\n",
		joinIDs(status.Voters), joinIDs(status.Learners), status.ID), nil
}

// AddReplica adds a node to this shard's group as a learner (promoted by the
// leader once caught up). Its addresses come from the meta group.
func (s *Store) AddReplica(node raft.NodeID) error {
	return s.changeMembers(raft.ConfChange{Type: raft.ConfAddLearner, Node: node})
}

// RemoveReplica removes a node from this shard's group.
func (s *Store) RemoveReplica(node raft.NodeID) error {
	return s.changeMembers(raft.ConfChange{Type: raft.ConfRemove, Node: node})
}

func joinIDs(ids []raft.NodeID) string {
	parts := make([]string, len(ids))
	for index, id := range ids {
		parts[index] = fmt.Sprint(id)
	}
	return strings.Join(parts, ",")
}

// translate turns node errors into errors the RESP server shows clients.
func (s *Store) translate(err error) error {
	var notLeader *raftnode.NotLeaderError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &notLeader):
		if addr, ok := s.clientAddr(notLeader.Leader); ok && notLeader.Leader != raft.None {
			// redis-cli -c follows MOVED replies to the given address.
			public, _ := s.public(notLeader.Leader)
			return MovedError(addr, public)
		}
		return clientError("TRYAGAIN no leader is known yet, retry shortly")
	case errors.Is(err, raftnode.ErrProposalDropped), errors.Is(err, raftnode.ErrLeadershipLost):
		return clientError("TRYAGAIN leadership changed, retry")
	case errors.Is(err, context.DeadlineExceeded):
		// The write may still commit: the outcome is unknown.
		return clientError("TRYAGAIN timed out; a write may or may not have been applied")
	case errors.Is(err, raftnode.ErrStopped):
		return clientError("ERR node is shutting down")
	default:
		return fmt.Errorf("kv: %w", err)
	}
}

// Status describes this node for the STATUS command.
func (s *Store) Status() string {
	status := s.node.Status()
	leaderAddr, _ := s.public(status.Leader)
	return fmt.Sprintf("id:%d\r\nrole:%s\r\nterm:%d\r\nleader:%d\r\nleader_addr:%s\r\n"+
		"last_index:%d\r\ncommit:%d\r\napplied:%d\r\nmachine_applied:%d\r\n",
		status.ID, status.State, status.Term, status.Leader, leaderAddr,
		status.LastIndex, status.Commit, status.Applied, s.machine.Applied())
}

// clientError is an error whose RESP error line is shown to the client as is.
// MovedError redirects to a node: internal connections (other nodes) get
// its internal client address, clients its public one (the same if empty).
func MovedError(internalAddr, publicAddr string) error {
	if publicAddr == "" {
		publicAddr = internalAddr
	}
	return movedError{internal: internalAddr, public: publicAddr}
}

type movedError struct{ internal, public string }

func (e movedError) Error() string { return "MOVED 0 " + e.public }
func (e movedError) RESP() string  { return e.Error() }
func (e movedError) RESPFor(internal bool) string {
	if internal {
		return "MOVED 0 " + e.internal
	}
	return e.Error()
}

type clientError string

func (e clientError) Error() string { return string(e) }

// RESP returns the error line (without the leading '-').
func (e clientError) RESP() string { return string(e) }
