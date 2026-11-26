package kv

import (
	"bytes"
	"context"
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
	timeout    time.Duration
}

// NewStore returns a Store for one node.
func NewStore(node *raftnode.Node, machine *Machine, clientAddr func(raft.NodeID) (string, bool)) *Store {
	return &Store{node: node, machine: machine, clientAddr: clientAddr, timeout: DefaultTimeout}
}

// MemberContext is the Context of a membership change: the new node's Raft
// and client addresses.
func MemberContext(raftAddr, clientAddr string) []byte {
	return []byte(raftAddr + "\n" + clientAddr)
}

// ParseMemberContext splits what MemberContext joined.
func ParseMemberContext(context []byte) (raftAddr, clientAddr string, ok bool) {
	raftAddr, clientAddr, ok = strings.Cut(string(context), "\n")
	return raftAddr, clientAddr, ok && raftAddr != "" && clientAddr != ""
}

// AddNode adds a node as a learner; the leader promotes it to voter once it
// has caught up.
func (s *Store) AddNode(id uint64, raftAddr, clientAddr string) error {
	return s.changeMembers(raft.ConfChange{Type: raft.ConfAddLearner, Node: raft.NodeID(id),
		Context: MemberContext(raftAddr, clientAddr)})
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
			addr, _ := s.clientAddr(id)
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
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.node.ReadBarrier(ctx); err != nil {
		return nil, false, s.translate(err)
	}
	return s.machine.Get(key)
}

func (s *Store) propose(command Command) error {
	for _, op := range command.Ops {
		if bytes.HasPrefix(op.Key, []byte(ReservedPrefix)) {
			return clientError("ERR keys starting with \\x00raft/ are reserved")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	return s.translate(s.node.Propose(ctx, command.Encode()))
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
			return clientError("MOVED 0 " + addr)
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
	leaderAddr, _ := s.clientAddr(status.Leader)
	return fmt.Sprintf("id:%d\r\nrole:%s\r\nterm:%d\r\nleader:%d\r\nleader_addr:%s\r\n"+
		"last_index:%d\r\ncommit:%d\r\napplied:%d\r\nmachine_applied:%d\r\n",
		status.ID, status.State, status.Term, status.Leader, leaderAddr,
		status.LastIndex, status.Commit, status.Applied, s.machine.Applied())
}

// clientError is an error whose RESP error line is shown to the client as is.
type clientError string

func (e clientError) Error() string { return string(e) }

// RESP returns the error line (without the leading '-').
func (e clientError) RESP() string { return string(e) }
