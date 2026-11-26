// Package raftnode runs a Raft node: it drives the pure core in
// internal/raft with a real clock, saves its state with internal/raftstore,
// sends its messages through a Transport, and applies committed entries to a
// StateMachine.
//
// One goroutine (the loop) owns the Raft core and the store. Everything else
// talks to it through channels, so the core needs no locks. After every input
// the loop handles the core's Ready in the required order: save (fsync), then
// send, then apply.
package raftnode

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"lsm/internal/raft"
	"lsm/internal/raftstore"
)

var (
	// ErrStopped is returned for proposals on a node that is stopping.
	ErrStopped = errors.New("raftnode: node stopped")
	// ErrProposalDropped is returned when a proposal's entry was overwritten
	// by a new leader before it committed. The command was not applied; the
	// client may retry it.
	ErrProposalDropped = errors.New("raftnode: proposal dropped by a new leader")
	// ErrLeadershipLost is returned by ReadBarrier when the node stopped
	// being leader before it could confirm the read. Retry on the leader.
	ErrLeadershipLost = errors.New("raftnode: leadership lost during read")
)

// NotLeaderError is returned by Propose on a node that is not the leader.
// Leader is the leader it knows of, or raft.None.
type NotLeaderError struct {
	Leader raft.NodeID
}

func (e *NotLeaderError) Error() string {
	if e.Leader == raft.None {
		return "raftnode: not the leader, leader unknown"
	}
	return fmt.Sprintf("raftnode: not the leader, leader is node %d", e.Leader)
}

// Unwrap lets errors.Is(err, raft.ErrNotLeader) match.
func (e *NotLeaderError) Unwrap() error { return raft.ErrNotLeader }

// Transport delivers messages to other nodes. Send must not block for long:
// it runs on the node's loop. Delivery is best effort; Raft tolerates lost,
// duplicated, and reordered messages.
type Transport interface {
	Send(messages []raft.Message)
}

// StateMachine receives committed entries, in log order, once each (after a
// restart, again from Applied() + 1). It must skip raft.EntryNoop entries
// but still count them as applied.
type StateMachine interface {
	Apply(entries []raft.Entry) error
	// Applied is the index of the last entry applied.
	Applied() uint64
	// Snapshot returns the state machine's whole state and the index it
	// covers (its Applied index). Everything in it must be durable before it
	// returns: the Raft log drops the entries it replaces.
	Snapshot() (data []byte, index uint64, err error)
	// Restore replaces the whole state with a snapshot's data; afterwards
	// Applied is the snapshot's index.
	Restore(data []byte) error
}

// Defaults for Config.
const (
	DefaultTickInterval  = 100 * time.Millisecond
	DefaultElectionTick  = 10 // election timeout 1–2 s with the default tick
	DefaultHeartbeatTick = 1
	// DefaultSnapshotEvery is how many applied entries trigger a snapshot
	// and log compaction.
	DefaultSnapshotEvery = 10000
	inboxSize            = 4096
)

// Config configures a node.
type Config struct {
	ID    raft.NodeID
	Peers []raft.NodeID
	// Dir holds the node's Raft state file.
	Dir string
	// TickInterval is the real time of one Raft tick.
	TickInterval  time.Duration
	ElectionTick  int
	HeartbeatTick int
	Transport     Transport
	StateMachine  StateMachine
	// SnapshotEvery is how many entries may be applied after the last
	// snapshot before the next one (default DefaultSnapshotEvery).
	SnapshotEvery uint64
	// OnConfChange, if set, is told about every membership change: first
	// when its entry is saved (committed false: the change is already in
	// effect, so the leader must be able to reach a new node), then when it
	// is applied (committed true). It runs on the node's loop.
	OnConfChange func(change raft.ConfChange, committed bool)
}

// Node is a running Raft node.
type Node struct {
	raft      *raft.Raft
	store     *raftstore.Store
	transport Transport
	machine   StateMachine
	tick      time.Duration
	dir       string
	onConf    func(raft.ConfChange, bool)
	// snapshot is the latest snapshot (with data), sent to followers that
	// need entries the log no longer has.
	snapshot      raft.Snapshot
	snapshotEvery uint64

	inbox     chan raft.Message
	proposals chan proposal
	reads     chan chan error
	stop      chan struct{}
	done      chan struct{}
	stopOnce  sync.Once

	// pending maps a proposed entry's index to its waiter (loop only).
	pending map[uint64]waiter
	// applied is the last index applied to the state machine (loop only).
	applied uint64
	// Reads (loop only): readWaiters by ReadIndex ID, and confirmed reads
	// waiting for the state machine to reach their index.
	nextReadID  uint64
	readWaiters map[uint64]chan error
	readyReads  []confirmedRead

	mu     sync.Mutex
	status raft.Status // copy published by the loop after each step
	err    error       // fatal loop error, if any
}

type proposal struct {
	data   []byte
	change *raft.ConfChange // a membership change instead of data
	reply  chan proposeResult
}

type proposeResult struct {
	index uint64
	term  uint64
	done  chan error
	err   error
}

type waiter struct {
	term uint64
	done chan error
}

type confirmedRead struct {
	index uint64
	done  chan error
}

// Start opens the node's state from cfg.Dir and starts its loop.
func Start(cfg Config) (*Node, error) {
	if cfg.Transport == nil || cfg.StateMachine == nil {
		return nil, errors.New("raftnode: Transport and StateMachine are required")
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = DefaultTickInterval
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = DefaultElectionTick
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = DefaultHeartbeatTick
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = DefaultSnapshotEvery
	}
	store, state, err := raftstore.Open(cfg.Dir)
	if err != nil {
		return nil, err
	}
	snapshot, err := readSnapshot(cfg.Dir)
	if err == nil && snapshot.Index < state.Snapshot.Index {
		err = fmt.Errorf("raftnode: snapshot file at %d is older than the log's compaction point %d",
			snapshot.Index, state.Snapshot.Index)
	}
	// A state machine behind the snapshot file (it crashed while restoring,
	// or lost unsynced writes) is restored from the file first.
	if err == nil && cfg.StateMachine.Applied() < snapshot.Index {
		err = cfg.StateMachine.Restore(snapshot.Data)
	}
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	core, err := raft.New(raft.Config{
		ID: cfg.ID, Peers: cfg.Peers,
		ElectionTick: cfg.ElectionTick, HeartbeatTick: cfg.HeartbeatTick,
		// Seed from the clock: identical seeds on every node would give
		// identical election timeouts and endless split votes.
		Rand:     newRand(cfg.ID),
		Snapshot: state.Snapshot, HardState: state.HardState, Entries: state.Entries,
		Applied: cfg.StateMachine.Applied(),
	})
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	n := &Node{
		raft: core, store: store, transport: cfg.Transport, machine: cfg.StateMachine,
		tick: cfg.TickInterval, dir: cfg.Dir, snapshot: snapshot, snapshotEvery: cfg.SnapshotEvery,
		onConf:      cfg.OnConfChange,
		inbox:       make(chan raft.Message, inboxSize),
		proposals:   make(chan proposal),
		reads:       make(chan chan error),
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
		pending:     make(map[uint64]waiter),
		applied:     cfg.StateMachine.Applied(),
		readWaiters: make(map[uint64]chan error),
	}
	n.status = core.Status()
	// Changes in the saved log are in effect again after a restart.
	n.notifyConf(state.Entries, false)
	go n.run()
	return n, nil
}

// Step hands a message from another node to this node. It never blocks: if
// the inbox is full the message is dropped, which Raft tolerates.
func (n *Node) Step(m raft.Message) {
	select {
	case n.inbox <- m:
	default:
	}
}

// ProposeConfChange proposes a membership change and returns once it is
// applied on this node. Errors are as for Propose, plus raft's
// ErrConfChangePending and ErrConfChangeNotReady (retry shortly).
func (n *Node) ProposeConfChange(ctx context.Context, change raft.ConfChange) error {
	return n.submit(ctx, proposal{change: &change})
}

// Propose replicates data and returns once it is committed and applied by
// this node's state machine. It fails with *NotLeaderError on a follower,
// ErrProposalDropped if a new leader overwrote the entry, ErrStopped if the
// node stops, or ctx's error. After a ctx error the entry may still commit
// later.
func (n *Node) Propose(ctx context.Context, data []byte) error {
	_, err := n.ProposeIndex(ctx, data)
	return err
}

// ProposeIndex is Propose, also returning the entry's log index once it is
// applied, so the caller can ask the state machine about its outcome.
func (n *Node) ProposeIndex(ctx context.Context, data []byte) (uint64, error) {
	return n.submitIndex(ctx, proposal{data: data})
}

func (n *Node) submit(ctx context.Context, p proposal) error {
	_, err := n.submitIndex(ctx, p)
	return err
}

func (n *Node) submitIndex(ctx context.Context, p proposal) (uint64, error) {
	reply := make(chan proposeResult, 1)
	p.reply = reply
	select {
	case n.proposals <- p:
	case <-n.done:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	result := <-reply
	if result.err != nil {
		return 0, result.err
	}
	select {
	case err := <-result.done:
		return result.index, err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// ReadBarrier returns once a read issued now may be served from this node's
// state machine and see every write that completed before the call: the
// leader confirms with a majority that it is still leader (ReadIndex), then
// waits until its state machine has applied the read's index. It fails with
// *NotLeaderError on a follower, ErrLeadershipLost if leadership ended
// meanwhile, ErrStopped, or ctx's error.
func (n *Node) ReadBarrier(ctx context.Context) error {
	done := make(chan error, 1)
	select {
	case n.reads <- done:
	case <-n.done:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Status returns the node's role, term, leader, and log positions.
func (n *Node) Status() raft.Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.status
}

// Stop stops the loop, fails waiting proposals with ErrStopped, closes the
// store, and returns the loop's fatal error, if any.
func (n *Node) Stop() error {
	n.stopOnce.Do(func() { close(n.stop) })
	<-n.done
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.err
}

// Done is closed when the loop has exited (after Stop, or a fatal error).
func (n *Node) Done() <-chan struct{} {
	return n.done
}

func (n *Node) run() {
	defer close(n.done)
	defer func() {
		for index, w := range n.pending {
			w.done <- ErrStopped
			delete(n.pending, index)
		}
		for id, done := range n.readWaiters {
			done <- ErrStopped
			delete(n.readWaiters, id)
		}
		for _, read := range n.readyReads {
			read.done <- ErrStopped
		}
		if err := n.store.Close(); err != nil {
			n.fail(err)
		}
	}()
	ticker := time.NewTicker(n.tick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.raft.Tick()
		case m := <-n.inbox:
			_ = n.raft.Step(m) // only fails for a message addressed elsewhere
			// Take every message already waiting, so one Ready (one fsync)
			// covers all of them.
			for drained := false; !drained; {
				select {
				case m := <-n.inbox:
					_ = n.raft.Step(m)
				default:
					drained = true
				}
			}
		case p := <-n.proposals:
			n.propose(p)
		case done := <-n.reads:
			n.nextReadID++
			if err := n.raft.ReadIndex(n.nextReadID); err != nil {
				done <- &NotLeaderError{Leader: n.raft.Status().Leader}
			} else {
				n.readWaiters[n.nextReadID] = done
			}
		case <-n.stop:
			return
		}
		if err := n.handleReady(); err != nil {
			n.fail(err)
			return
		}
		n.publish()
	}
}

// propose hands a proposal to the core and registers its waiter.
func (n *Node) propose(p proposal) {
	var index uint64
	var err error
	if p.change != nil {
		index, err = n.raft.ProposeConfChange(*p.change)
	} else {
		index, err = n.raft.Propose(p.data)
	}
	if errors.Is(err, raft.ErrNotLeader) {
		p.reply <- proposeResult{err: &NotLeaderError{Leader: n.raft.Status().Leader}}
		return
	}
	if err != nil {
		p.reply <- proposeResult{err: err}
		return
	}
	w := waiter{term: n.raft.Status().Term, done: make(chan error, 1)}
	n.pending[index] = w
	p.reply <- proposeResult{index: index, term: w.term, done: w.done}
}

// handleReady processes the core's output until it has nothing left, in the
// order the core requires: save, send, apply.
func (n *Node) handleReady() error {
	for n.raft.HasReady() {
		rd := n.raft.Ready()
		if rd.Snapshot != nil {
			// Keep the snapshot before the log forgets what it replaces.
			if err := writeSnapshot(n.dir, *rd.Snapshot); err != nil {
				return fmt.Errorf("raftnode: save snapshot: %w", err)
			}
			n.snapshot = *rd.Snapshot
		}
		if err := n.store.Save(rd); err != nil {
			return fmt.Errorf("raftnode: save: %w", err)
		}
		n.notifyConf(rd.Entries, false)
		for index, m := range rd.Messages {
			if m.Type == raft.MsgSnapshot {
				// The core sends only the position; attach the data.
				snapshot := n.snapshot
				rd.Messages[index].Snapshot = &snapshot
			}
		}
		if len(rd.Messages) > 0 {
			n.transport.Send(rd.Messages)
		}
		if rd.Snapshot != nil {
			if err := n.machine.Restore(rd.Snapshot.Data); err != nil {
				return fmt.Errorf("raftnode: restore snapshot: %w", err)
			}
			n.applied = rd.Snapshot.Index
		}
		if len(rd.CommittedEntries) > 0 {
			if err := n.machine.Apply(rd.CommittedEntries); err != nil {
				return fmt.Errorf("raftnode: apply: %w", err)
			}
			n.applied = rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
			n.notifyConf(rd.CommittedEntries, true)
			n.resolve(rd.CommittedEntries)
		}
		for _, state := range rd.ReadStates {
			done, ok := n.readWaiters[state.ID]
			if !ok {
				continue
			}
			delete(n.readWaiters, state.ID)
			if !state.OK {
				done <- ErrLeadershipLost
				continue
			}
			n.readyReads = append(n.readyReads, confirmedRead{index: state.Index, done: done})
		}
		n.releaseReads()
		if err := n.maybeSnapshot(); err != nil {
			return err
		}
	}
	return nil
}

// maybeSnapshot takes a snapshot and compacts the log once enough entries
// have been applied since the last one. The snapshot file is written before
// the next Ready lets the log drop the entries.
func (n *Node) maybeSnapshot() error {
	if n.applied < n.raft.Status().SnapshotIndex+n.snapshotEvery {
		return nil
	}
	data, index, err := n.machine.Snapshot()
	if err != nil {
		return fmt.Errorf("raftnode: take snapshot: %w", err)
	}
	position, err := n.raft.Compact(index)
	if err != nil {
		return err
	}
	snapshot := position // index, term, and the members as of index
	snapshot.Data = data
	if err := writeSnapshot(n.dir, snapshot); err != nil {
		return fmt.Errorf("raftnode: save snapshot: %w", err)
	}
	n.snapshot = snapshot
	return nil
}

// notifyConf tells OnConfChange about the membership changes in entries.
func (n *Node) notifyConf(entries []raft.Entry, committed bool) {
	if n.onConf == nil {
		return
	}
	for _, entry := range entries {
		if entry.Type == raft.EntryConfChange {
			if change, err := raft.DecodeConfChange(entry.Data); err == nil {
				n.onConf(change, committed)
			}
		}
	}
}

// releaseReads answers confirmed reads whose index has been applied.
func (n *Node) releaseReads() {
	remaining := n.readyReads[:0]
	for _, read := range n.readyReads {
		if read.index <= n.applied {
			read.done <- nil
		} else {
			remaining = append(remaining, read)
		}
	}
	n.readyReads = remaining
}

// resolve wakes the proposals whose index was just applied. If the entry at
// a proposal's index has a different term, a new leader replaced it: that
// proposal was dropped.
func (n *Node) resolve(entries []raft.Entry) {
	for _, entry := range entries {
		w, ok := n.pending[entry.Index]
		if !ok {
			continue
		}
		delete(n.pending, entry.Index)
		if entry.Term == w.term {
			w.done <- nil
		} else {
			w.done <- ErrProposalDropped
		}
	}
}

func (n *Node) publish() {
	status := n.raft.Status()
	n.mu.Lock()
	n.status = status
	n.mu.Unlock()
}

func (n *Node) fail(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.err == nil {
		n.err = err
	}
}
