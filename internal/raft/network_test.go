package raft

import (
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"
)

// memoryStorage is a simulated disk for one node: what it saved from each
// Ready, following the rules on Ready. It survives the node's crashes.
type memoryStorage struct {
	hardState HardState
	entries   []Entry
}

// save stores a Ready's state. It reports an error when Ready asks to save
// entries that would leave a gap: something before them was never saved.
func (s *memoryStorage) save(rd Ready) error {
	if rd.HardStateChanged {
		s.hardState = rd.HardState
	}
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		if first > uint64(len(s.entries))+1 {
			return fmt.Errorf("asked to save entries from %d, but storage holds only %d: entries %d..%d were never saved",
				first, len(s.entries), len(s.entries)+1, first-1)
		}
		s.entries = append(s.entries[:first-1], rd.Entries...)
	}
	return nil
}

// network is a simulated cluster for tests. It runs every node in the test's
// goroutine and controls message delivery: messages can be delayed,
// reordered, dropped, or blocked between partitioned nodes, and nodes can
// crash and restart from what they saved. Everything is driven by one seeded
// random source, so a failing seed reproduces exactly.
type network struct {
	t     *testing.T
	nodes map[NodeID]*Raft
	ids   []NodeID
	rand  *rand.Rand

	// storage is each node's simulated disk; down marks crashed nodes.
	storage map[NodeID]*memoryStorage
	down    map[NodeID]bool
	// applied collects committed entries handed out by each node's Ready,
	// until a test takes them; appliedNext is the index each node must hand
	// out next (it restarts from 1 after a crash, as the state machine is
	// rebuilt by applying the log again).
	applied     map[NodeID][]Entry
	appliedNext map[NodeID]uint64

	// inflight holds sent messages that have not been delivered yet.
	inflight []Message
	// blocked[from][to] drops every message from one node to another.
	blocked map[NodeID]map[NodeID]bool
	// readStates collects ReadStates handed out by Ready (see round2).
	readStates []ReadState
	// dropRate is the chance that any message is lost.
	dropRate float64
	// delayRate is the chance that a message waits for a later round.
	delayRate float64
}

func newNetwork(t *testing.T, size int, seed int64) *network {
	t.Helper()
	ids := make([]NodeID, size)
	for index := range ids {
		ids[index] = NodeID(index + 1)
	}
	random := rand.New(rand.NewSource(seed))
	nw := &network{
		t: t, nodes: make(map[NodeID]*Raft), ids: ids, rand: random,
		blocked: make(map[NodeID]map[NodeID]bool),
		storage: make(map[NodeID]*memoryStorage), down: make(map[NodeID]bool),
		applied: make(map[NodeID][]Entry), appliedNext: make(map[NodeID]uint64),
	}
	for _, id := range ids {
		nw.storage[id] = &memoryStorage{}
		nw.start(id)
	}
	return nw
}

// start creates node id from what its storage holds.
func (nw *network) start(id NodeID) {
	nw.t.Helper()
	storage := nw.storage[id]
	node, err := New(Config{
		ID: id, Peers: nw.ids, ElectionTick: 10, HeartbeatTick: 1,
		Rand:      rand.New(rand.NewSource(nw.rand.Int63())),
		HardState: storage.hardState, Entries: slices.Clone(storage.entries),
	})
	if err != nil {
		nw.t.Fatal(err)
	}
	nw.nodes[id] = node
	nw.down[id] = false
	nw.appliedNext[id] = 1
}

// crash stops node id: its memory is lost, messages to it are dropped, and
// it does nothing until restart. Its storage keeps what it saved.
func (nw *network) crash(id NodeID) {
	nw.down[id] = true
}

// restart brings a crashed node back from its storage.
func (nw *network) restart(id NodeID) {
	nw.start(id)
}

// takeApplied returns the entries node id applied since the last call.
func (nw *network) takeApplied(id NodeID) []Entry {
	applied := nw.applied[id]
	nw.applied[id] = nil
	return applied
}

// round advances simulated time by one tick: every node ticks, then
// messages are delivered, including the replies they trigger, until none is
// left. A message picked for delay waits until the next round.
func (nw *network) round() {
	for _, id := range nw.ids {
		if !nw.down[id] {
			nw.nodes[id].Tick()
		}
	}
	nw.collect()
	var delayed []Message
	delivered := 0
	for len(nw.inflight) > 0 {
		// A correct cluster settles within a round; endless back-and-forth
		// means a bug (for example a reply that always triggers a resend).
		if delivered > 100000 {
			nw.t.Fatalf("message storm: over %d messages in one round, e.g. %v", delivered, nw.inflight[0])
		}
		delivered += len(nw.inflight)
		pending := nw.inflight
		nw.inflight = nil
		nw.rand.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })
		for _, m := range pending {
			switch {
			case nw.down[m.To], nw.blocked[m.From][m.To], nw.rand.Float64() < nw.dropRate:
				// lost
			case nw.rand.Float64() < nw.delayRate:
				delayed = append(delayed, m)
			default:
				if err := nw.nodes[m.To].Step(m); err != nil {
					nw.t.Fatalf("Step(%v): %v", m, err)
				}
			}
		}
		nw.collect()
	}
	nw.inflight = delayed
}

// collect handles every running node's Ready in the required order: save
// to its storage, then send its messages, then hand out committed entries.
func (nw *network) collect() {
	for _, id := range nw.ids {
		if nw.down[id] {
			continue
		}
		rd := nw.nodes[id].Ready()
		if err := nw.storage[id].save(rd); err != nil {
			nw.t.Fatalf("node %d: %v", id, err)
		}
		nw.inflight = append(nw.inflight, rd.Messages...)
		for _, entry := range rd.CommittedEntries {
			if entry.Index != nw.appliedNext[id] {
				nw.t.Fatalf("node %d handed out entry %d, want %d: committed entries out of order", id, entry.Index, nw.appliedNext[id])
			}
			nw.appliedNext[id]++
		}
		nw.applied[id] = append(nw.applied[id], rd.CommittedEntries...)
		nw.readStates = append(nw.readStates, rd.ReadStates...)
	}
}

// round2 runs a round and returns the ReadStates produced during it.
func (nw *network) round2() []ReadState {
	nw.round()
	states := nw.readStates
	nw.readStates = nil
	return states
}

// runUntil runs rounds until done returns true, failing after maxRounds.
func (nw *network) runUntil(maxRounds int, done func() bool) {
	nw.t.Helper()
	for range maxRounds {
		if done() {
			return
		}
		nw.round()
	}
	if !done() {
		nw.t.Fatalf("condition not reached after %d rounds: %v", maxRounds, nw.statuses())
	}
}

// partition splits the cluster into groups that cannot reach each other.
// Nodes not listed in any group are cut off from everyone.
func (nw *network) partition(groups ...[]NodeID) {
	group := make(map[NodeID]int)
	for index, members := range groups {
		for _, id := range members {
			group[id] = index + 1
		}
	}
	nw.blocked = make(map[NodeID]map[NodeID]bool)
	for _, from := range nw.ids {
		nw.blocked[from] = make(map[NodeID]bool)
		for _, to := range nw.ids {
			if from != to && (group[from] == 0 || group[from] != group[to]) {
				nw.blocked[from][to] = true
			}
		}
	}
}

// heal removes every partition.
func (nw *network) heal() {
	nw.blocked = make(map[NodeID]map[NodeID]bool)
}

// leaders returns the nodes, among ids (or all nodes if none given), that
// currently believe they are leader.
func (nw *network) leaders(ids ...NodeID) []NodeID {
	if len(ids) == 0 {
		ids = nw.ids
	}
	var leaders []NodeID
	for _, id := range ids {
		if !nw.down[id] && nw.nodes[id].Status().State == Leader {
			leaders = append(leaders, id)
		}
	}
	return leaders
}

// stableLeader reports the single leader that every listed node agrees on,
// at one term, or None if there is no such agreement yet.
func (nw *network) stableLeader(ids ...NodeID) NodeID {
	if len(ids) == 0 {
		ids = nw.ids
	}
	leaders := nw.leaders(ids...)
	if len(leaders) != 1 {
		return None
	}
	want := nw.nodes[leaders[0]].Status()
	for _, id := range ids {
		if nw.down[id] {
			continue
		}
		status := nw.nodes[id].Status()
		if status.Leader != want.ID || status.Term != want.Term {
			return None
		}
	}
	return want.ID
}

func (nw *network) statuses() []Status {
	statuses := make([]Status, 0, len(nw.ids))
	for _, id := range slices.Sorted(maps.Keys(nw.nodes)) {
		statuses = append(statuses, nw.nodes[id].Status())
	}
	return statuses
}

// sent returns the messages from the node's next Ready, discarding the rest
// of it. For unit tests that drive a single node by hand.
func (r *Raft) sent() []Message {
	return r.Ready().Messages
}

// committed returns the committed entries from the node's next Ready,
// discarding the rest of it.
func (r *Raft) committed() []Entry {
	return r.Ready().CommittedEntries
}
