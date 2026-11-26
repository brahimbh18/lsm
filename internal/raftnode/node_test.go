package raftnode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"lsm/internal/raft"
)

// memoryTransport delivers messages between nodes in one process. It can
// cut nodes off, to simulate a network partition.
type memoryTransport struct {
	hub  *hub
	from raft.NodeID
}

func (t memoryTransport) Send(messages []raft.Message) {
	for _, m := range messages {
		t.hub.deliver(t.from, m)
	}
}

type hub struct {
	mu    sync.Mutex
	nodes map[raft.NodeID]*Node
	cut   map[raft.NodeID]bool
}

func (h *hub) deliver(from raft.NodeID, m raft.Message) {
	h.mu.Lock()
	target, blocked := h.nodes[m.To], h.cut[from] || h.cut[m.To]
	h.mu.Unlock()
	if target != nil && !blocked {
		target.Step(m)
	}
}

// recorder is a StateMachine that keeps the data of every applied entry.
type recorder struct {
	mu      sync.Mutex
	applied uint64
	data    []string
}

func (r *recorder) Apply(entries []raft.Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, entry := range entries {
		if entry.Index != r.applied+1 {
			return fmt.Errorf("applied index %d after %d", entry.Index, r.applied)
		}
		r.applied = entry.Index
		if entry.Type == raft.EntryNormal {
			r.data = append(r.data, string(entry.Data))
		}
	}
	return nil
}

// Applied is 0 at start: a restarted recorder is rebuilt from the snapshot
// file and the log, like a state machine that keeps nothing on disk.
func (r *recorder) Applied() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

type recorderSnapshot struct {
	Applied uint64
	Data    []string
}

func (r *recorder) Snapshot() ([]byte, uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, err := json.Marshal(recorderSnapshot{Applied: r.applied, Data: r.data})
	return data, r.applied, err
}

func (r *recorder) Restore(data []byte) error {
	var snapshot recorderSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied, r.data = snapshot.Applied, snapshot.Data
	return nil
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.data)
}

type cluster struct {
	t             *testing.T
	snapshotEvery uint64
	ids           []raft.NodeID
	dir           string
	hub           *hub
	machines      map[raft.NodeID]*recorder
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), hub: &hub{nodes: make(map[raft.NodeID]*Node), cut: make(map[raft.NodeID]bool)},
		machines: make(map[raft.NodeID]*recorder)}
	for index := range size {
		c.ids = append(c.ids, raft.NodeID(index+1))
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

// start (re)starts node id from its directory with a fresh state machine,
// which the node rebuilds by applying its log again.
func (c *cluster) start(id raft.NodeID) {
	c.t.Helper()
	machine := &recorder{}
	node, err := Start(Config{
		ID: id, Peers: c.ids, Dir: filepath.Join(c.dir, fmt.Sprint(id)),
		TickInterval: 2 * time.Millisecond, ElectionTick: 10, HeartbeatTick: 1,
		Transport: memoryTransport{hub: c.hub, from: id}, StateMachine: machine,
		SnapshotEvery: c.snapshotEvery,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.hub.mu.Lock()
	c.hub.nodes[id] = node
	c.hub.mu.Unlock()
	c.machines[id] = machine
}

func (c *cluster) stop(id raft.NodeID) {
	c.hub.mu.Lock()
	node := c.hub.nodes[id]
	delete(c.hub.nodes, id)
	c.hub.mu.Unlock()
	if node != nil {
		if err := node.Stop(); err != nil {
			c.t.Errorf("node %d stopped with error: %v", id, err)
		}
	}
}

func (c *cluster) node(id raft.NodeID) *Node {
	c.hub.mu.Lock()
	defer c.hub.mu.Unlock()
	return c.hub.nodes[id]
}

func (c *cluster) setCut(id raft.NodeID, cut bool) {
	c.hub.mu.Lock()
	c.hub.cut[id] = cut
	c.hub.mu.Unlock()
}

// waitFor polls condition until it holds, failing after timeout.
func (c *cluster) waitFor(timeout time.Duration, what string, condition func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s", what)
}

// leader waits until exactly one running, reachable node leads and every
// such node agrees, then returns it.
func (c *cluster) leader(among ...raft.NodeID) raft.NodeID {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	var leader raft.NodeID
	c.waitFor(5*time.Second, "a leader", func() bool {
		leader = raft.None
		var term uint64
		for _, id := range among {
			node := c.node(id)
			if node == nil {
				continue
			}
			status := node.Status()
			if status.State == raft.Leader {
				if leader != raft.None {
					return false
				}
				leader, term = id, status.Term
			}
		}
		if leader == raft.None {
			return false
		}
		for _, id := range among {
			if node := c.node(id); node != nil {
				if status := node.Status(); status.Leader != leader || status.Term != term {
					return false
				}
			}
		}
		return true
	})
	return leader
}

func (c *cluster) propose(id raft.NodeID, data string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.node(id).Propose(ctx, []byte(data))
}

// waitApplied waits until every listed node has applied exactly want.
func (c *cluster) waitApplied(want []string, ids ...raft.NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.ids
	}
	c.waitFor(5*time.Second, fmt.Sprintf("nodes %v to apply %d entries", ids, len(want)), func() bool {
		for _, id := range ids {
			if !slices.Equal(c.machines[id].snapshot(), want) {
				return false
			}
		}
		return true
	})
}

func TestProposalsAreAppliedOnEveryNode(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	var want []string
	for index := range 20 {
		data := fmt.Sprintf("cmd-%d", index)
		if err := c.propose(leader, data); err != nil {
			t.Fatalf("Propose(%s): %v", data, err)
		}
		want = append(want, data)
		// Propose returns after the leader applied the entry.
		if got := c.machines[leader].snapshot(); !slices.Equal(got, want) {
			t.Fatalf("leader applied %v after Propose returned, want %v", got, want)
		}
	}
	c.waitApplied(want)
}

func TestProposeOnFollowerNamesTheLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	follower := raft.NodeID(1)
	if follower == leader {
		follower = 2
	}
	err := c.propose(follower, "x")
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) || notLeader.Leader != leader {
		t.Fatalf("Propose on follower: err = %v, want NotLeaderError{Leader: %d}", err, leader)
	}
	if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatal("NotLeaderError does not match raft.ErrNotLeader")
	}
}

func TestConcurrentProposalsAreAppliedOnceInTheSameOrder(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	var wg sync.WaitGroup
	errs := make(chan error, 100)
	for client := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range 10 {
				if err := c.propose(leader, fmt.Sprintf("c%d-%d", client, index)); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	order := c.machines[leader].snapshot()
	if len(order) != 100 {
		t.Fatalf("leader applied %d entries, want 100", len(order))
	}
	seen := make(map[string]bool)
	for _, data := range order {
		if seen[data] {
			t.Fatalf("%s applied twice", data)
		}
		seen[data] = true
	}
	c.waitApplied(order) // every node, same order
}

func TestLeaderFailoverAndRejoin(t *testing.T) {
	c := newCluster(t, 3)
	oldLeader := c.leader()
	if err := c.propose(oldLeader, "before"); err != nil {
		t.Fatal(err)
	}

	// Stop the leader: the other two elect a new one and keep working.
	c.stop(oldLeader)
	var rest []raft.NodeID
	for _, id := range c.ids {
		if id != oldLeader {
			rest = append(rest, id)
		}
	}
	newLeader := c.leader(rest...)
	if err := c.propose(newLeader, "after"); err != nil {
		t.Fatal(err)
	}
	c.waitApplied([]string{"before", "after"}, rest...)

	// Restart the old leader from its directory: it rejoins as a follower,
	// re-applies its saved log, and catches up on what it missed.
	c.start(oldLeader)
	c.waitApplied([]string{"before", "after"})
	if status := c.node(oldLeader).Status(); status.State == raft.Leader && status.Term <= c.node(newLeader).Status().Term {
		t.Fatalf("restarted old leader leads again in an old term: %+v", status)
	}
}

func TestWholeClusterRestartsFromDisk(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	want := []string{"a", "b", "c"}
	for _, data := range want {
		if err := c.propose(leader, data); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(want)
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.waitApplied(want)
	leader = c.leader()
	if err := c.propose(leader, "d"); err != nil {
		t.Fatal(err)
	}
	c.waitApplied(append(want, "d"))
}

func TestProposalWithoutMajorityWaitsUntilItsContextEnds(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	for _, id := range c.ids {
		if id != leader {
			c.setCut(id, true)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := c.node(leader).Propose(ctx, []byte("lonely")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Propose with no majority: err = %v, want context.DeadlineExceeded", err)
	}
	for _, id := range c.ids {
		c.setCut(id, false)
	}
}

func TestProposalOverwrittenByNewLeaderIsDropped(t *testing.T) {
	c := newCluster(t, 3)
	oldLeader := c.leader()
	// Cut the leader off; its proposal cannot commit.
	c.setCut(oldLeader, true)
	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result <- c.node(oldLeader).Propose(ctx, []byte("lost"))
	}()
	var rest []raft.NodeID
	for _, id := range c.ids {
		if id != oldLeader {
			rest = append(rest, id)
		}
	}
	newLeader := c.leader(rest...)
	if err := c.propose(newLeader, "kept"); err != nil {
		t.Fatal(err)
	}
	// Heal: the old leader learns the new term and its uncommitted entry is
	// replaced by the new leader's entries at the same index.
	c.setCut(oldLeader, false)
	select {
	case err := <-result:
		if !errors.Is(err, ErrProposalDropped) {
			t.Fatalf("overwritten proposal: err = %v, want %v", err, ErrProposalDropped)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("overwritten proposal never returned")
	}
	c.waitApplied([]string{"kept"})
}

func TestStopFailsWaitingProposals(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	for _, id := range c.ids {
		if id != leader {
			c.setCut(id, true)
		}
	}
	result := make(chan error, 1)
	go func() { result <- c.node(leader).Propose(context.Background(), []byte("x")) }()
	c.waitFor(time.Second, "the proposal to be in the log", func() bool {
		return c.node(leader).Status().LastIndex >= 2
	})
	c.stop(leader)
	select {
	case err := <-result:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("Propose during Stop: err = %v, want %v", err, ErrStopped)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Propose still waiting after Stop: waiting proposals must be failed")
	}
}

func TestStartRequiresTransportAndStateMachine(t *testing.T) {
	if _, err := Start(Config{ID: 1, Peers: []raft.NodeID{1}, Dir: t.TempDir()}); err == nil {
		t.Fatal("Start without Transport and StateMachine succeeded")
	}
}

func TestFiveNodesTolerateTwoFailures(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.leader()
	var down []raft.NodeID
	for _, id := range c.ids {
		if id != leader && len(down) < 2 {
			down = append(down, id)
		}
	}
	for _, id := range down {
		c.stop(id)
	}
	if err := c.propose(leader, "with 3 of 5"); err != nil {
		t.Fatalf("3 of 5 nodes is a majority, Propose failed: %v", err)
	}
	for _, id := range down {
		c.start(id)
	}
	c.waitApplied([]string{"with 3 of 5"})
}

func TestReadBarrierSeesCompletedWritesOnlyOnTheLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	if err := c.propose(leader, "w"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(leader).ReadBarrier(ctx); err != nil {
		t.Fatalf("ReadBarrier on the leader: %v", err)
	}
	if got := c.machines[leader].snapshot(); !slices.Equal(got, []string{"w"}) {
		t.Fatalf("after ReadBarrier the leader has %v, want the completed write", got)
	}
	follower := raft.NodeID(1)
	if follower == leader {
		follower = 2
	}
	var notLeader *NotLeaderError
	if err := c.node(follower).ReadBarrier(ctx); !errors.As(err, &notLeader) || notLeader.Leader != leader {
		t.Fatalf("ReadBarrier on a follower: err = %v, want NotLeaderError{%d}", err, leader)
	}
}

func TestReadBarrierOnCutOffLeaderDoesNotSucceed(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	for _, id := range c.ids {
		if id != leader {
			c.setCut(id, true)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := c.node(leader).ReadBarrier(ctx)
	if err == nil {
		t.Fatal("a cut-off leader confirmed a read: it could serve stale data")
	}
}

// newSnapshottingCluster is newCluster with snapshots every 10 entries.
func newSnapshottingCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{t: t, snapshotEvery: 10, dir: t.TempDir(),
		hub: &hub{nodes: make(map[raft.NodeID]*Node), cut: make(map[raft.NodeID]bool)}, machines: make(map[raft.NodeID]*recorder)}
	for index := range size {
		c.ids = append(c.ids, raft.NodeID(index+1))
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func TestLaggingFollowerCatchesUpFromASnapshot(t *testing.T) {
	c := newSnapshottingCluster(t, 3)
	leader := c.leader()
	follower := raft.NodeID(1)
	if follower == leader {
		follower = 2
	}
	c.stop(follower)
	var want []string
	for index := range 50 {
		data := fmt.Sprintf("cmd-%d", index)
		if err := c.propose(leader, data); err != nil {
			t.Fatal(err)
		}
		want = append(want, data)
	}
	if index := c.node(leader).Status().SnapshotIndex; index < 40 {
		t.Fatalf("leader's log compacted only to %d after 50 entries with snapshots every 10", index)
	}
	logFile := filepath.Join(c.dir, fmt.Sprint(leader), "raft.log")
	if info, err := os.Stat(logFile); err != nil || info.Size() > 2000 {
		t.Fatalf("leader's Raft log is %d bytes (err %v); compaction should keep it small", info.Size(), err)
	}
	// The follower missed entries the leader no longer has: it must get a
	// snapshot.
	c.start(follower)
	c.waitApplied(want)
	if status := c.node(follower).Status(); status.SnapshotIndex == 0 {
		t.Fatalf("follower caught up without a snapshot: %+v", status)
	}
}

func TestClusterRestartsFromSnapshotsAndLogs(t *testing.T) {
	c := newSnapshottingCluster(t, 3)
	leader := c.leader()
	var want []string
	for index := range 35 {
		data := fmt.Sprintf("cmd-%d", index)
		if err := c.propose(leader, data); err != nil {
			t.Fatal(err)
		}
		want = append(want, data)
	}
	c.waitApplied(want)
	for _, id := range c.ids {
		c.stop(id)
	}
	// The recorders keep nothing on disk: they come back from the snapshot
	// file plus the entries after it.
	for _, id := range c.ids {
		c.start(id)
	}
	c.waitApplied(want)
	leader = c.leader()
	if err := c.propose(leader, "after"); err != nil {
		t.Fatal(err)
	}
	c.waitApplied(append(want, "after"))
}
