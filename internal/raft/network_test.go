package raft

import (
	"maps"
	"math/rand"
	"slices"
	"testing"
)

// network is a simulated cluster for tests. It runs every node in the test's
// goroutine and controls message delivery: messages can be delayed,
// reordered, dropped, or blocked between partitioned nodes. Everything is
// driven by one seeded random source, so a failing seed reproduces exactly.
type network struct {
	t     *testing.T
	nodes map[NodeID]*Raft
	ids   []NodeID
	rand  *rand.Rand

	// inflight holds sent messages that have not been delivered yet.
	inflight []Message
	// blocked[from][to] drops every message from one node to another.
	blocked map[NodeID]map[NodeID]bool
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
	}
	for _, id := range ids {
		node, err := New(Config{
			ID: id, Peers: ids, ElectionTick: 10, HeartbeatTick: 1,
			Rand: rand.New(rand.NewSource(random.Int63())),
		})
		if err != nil {
			t.Fatal(err)
		}
		nw.nodes[id] = node
	}
	return nw
}

// round advances simulated time by one tick: every node ticks, then
// messages are delivered, including the replies they trigger, until none is
// left. A message picked for delay waits until the next round.
func (nw *network) round() {
	for _, id := range nw.ids {
		nw.nodes[id].Tick()
	}
	nw.collect()
	var delayed []Message
	for len(nw.inflight) > 0 {
		pending := nw.inflight
		nw.inflight = nil
		nw.rand.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })
		for _, m := range pending {
			switch {
			case nw.blocked[m.From][m.To], nw.rand.Float64() < nw.dropRate:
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

// collect moves every node's outbox into the network.
func (nw *network) collect() {
	for _, id := range nw.ids {
		nw.inflight = append(nw.inflight, nw.nodes[id].Messages()...)
	}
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
		if nw.nodes[id].Status().State == Leader {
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
