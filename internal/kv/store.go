package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	// clientAddrs maps each node to the address clients reach it at, for
	// redirects.
	clientAddrs map[raft.NodeID]string
	timeout     time.Duration
}

// NewStore returns a Store for one node.
func NewStore(node *raftnode.Node, machine *Machine, clientAddrs map[raft.NodeID]string) *Store {
	return &Store{node: node, machine: machine, clientAddrs: clientAddrs, timeout: DefaultTimeout}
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
		if addr, ok := s.clientAddrs[notLeader.Leader]; ok && notLeader.Leader != raft.None {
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
	leaderAddr := s.clientAddrs[status.Leader]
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
