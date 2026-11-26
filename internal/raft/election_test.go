package raft

import (
	"fmt"
	"testing"
)

func newNode(t *testing.T, id NodeID, peers ...NodeID) *Raft {
	t.Helper()
	node, err := New(Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 1})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestNewValidatesConfig(t *testing.T) {
	for _, test := range []struct {
		name   string
		config Config
	}{
		{"no ID", Config{Peers: []NodeID{1}, ElectionTick: 10, HeartbeatTick: 1}},
		{"ID not in peers", Config{ID: 1, Peers: []NodeID{2, 3}, ElectionTick: 10, HeartbeatTick: 1}},
		{"duplicate peer", Config{ID: 1, Peers: []NodeID{1, 2, 2}, ElectionTick: 10, HeartbeatTick: 1}},
		{"None as peer", Config{ID: 1, Peers: []NodeID{1, None}, ElectionTick: 10, HeartbeatTick: 1}},
		{"heartbeat not below election", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 5, HeartbeatTick: 5}},
		{"zero heartbeat", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 10}},
	} {
		if _, err := New(test.config); err == nil {
			t.Errorf("%s: New succeeded, want an error", test.name)
		}
	}
}

func TestNodeStartsAsFollowerAtTermZero(t *testing.T) {
	status := newNode(t, 1, 1, 2, 3).Status()
	if status.State != Follower || status.Term != 0 || status.Leader != None {
		t.Fatalf("Status() = %+v, want follower at term 0 with no leader", status)
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	node := newNode(t, 1, 1)
	for range 20 {
		node.Tick()
	}
	if status := node.Status(); status.State != Leader || status.Term != 1 || status.Leader != 1 {
		t.Fatalf("Status() = %+v, want leader of term 1", status)
	}
	if msgs := node.sent(); len(msgs) != 0 {
		t.Fatalf("a single node sent messages: %v", msgs)
	}
}

func TestElectionTimeoutStartsPreVote(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	// The timeout is random in [10, 20): nothing may happen before tick 10,
	// and the pre-vote must have started by tick 20.
	for range 9 {
		node.Tick()
	}
	if status := node.Status(); status.State != Follower {
		t.Fatalf("after 9 ticks: %+v, want still follower", status)
	}
	for range 11 {
		node.Tick()
	}
	status := node.Status()
	if status.State != PreCandidate || status.Term != 0 {
		t.Fatalf("after 20 ticks: %+v, want pre-candidate still at term 0", status)
	}
	msgs := node.sent()
	if len(msgs) != 2 {
		t.Fatalf("sent %v, want one PreVote to each of the 2 other nodes", msgs)
	}
	for _, m := range msgs {
		if m.Type != MsgPreVote || m.Term != 1 || m.From != 1 {
			t.Fatalf("sent %v, want PreVote for term 1", m)
		}
	}
	// A majority of pre-votes starts the real election.
	node.Step(Message{Type: MsgPreVoteResponse, From: 2, To: 1, Term: 1, Granted: true})
	if status := node.Status(); status.State != Candidate || status.Term != 1 {
		t.Fatalf("after a granted pre-vote: %+v, want candidate at term 1", status)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	vote := func(candidate NodeID, term uint64) bool {
		t.Helper()
		if err := node.Step(Message{Type: MsgRequestVote, From: candidate, To: 1, Term: term}); err != nil {
			t.Fatal(err)
		}
		msgs := node.sent()
		if len(msgs) != 1 || msgs[0].Type != MsgRequestVoteResponse || msgs[0].To != candidate {
			t.Fatalf("reply = %v, want one RequestVoteResponse to %d", msgs, candidate)
		}
		return msgs[0].Granted
	}
	if !vote(2, 5) {
		t.Fatal("first request in term 5 was denied")
	}
	if vote(3, 5) {
		t.Fatal("a second candidate got a vote in the same term")
	}
	if !vote(2, 5) {
		t.Fatal("a repeated request from the same candidate was denied")
	}
	// A new term starts with no vote cast.
	if !vote(3, 6) {
		t.Fatal("request in a newer term was denied")
	}
}

func TestStaleTermRequestsAreRejectedWithCurrentTerm(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	if err := node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 5}); err != nil {
		t.Fatal(err)
	}
	node.sent()
	for _, request := range []MessageType{MsgRequestVote, MsgAppendEntries} {
		if err := node.Step(Message{Type: request, From: 3, To: 1, Term: 3}); err != nil {
			t.Fatal(err)
		}
		msgs := node.sent()
		if len(msgs) != 1 || msgs[0].Term != 5 || msgs[0].Granted || msgs[0].Success {
			t.Fatalf("reply to stale %v = %v, want a rejection carrying term 5", request, msgs)
		}
	}
	if status := node.Status(); status.Term != 5 || status.Leader != 2 {
		t.Fatalf("Status() = %+v: a stale message changed the node", status)
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leader := nw.nodes[nw.stableLeader()]
	term := leader.Status().Term

	// A message from a later term, even a vote request from a candidate that
	// has not won, tells the leader its term is over.
	other := NodeID(1)
	if other == leader.id {
		other = 2
	}
	if err := leader.Step(Message{Type: MsgRequestVote, From: other, To: leader.id, Term: term + 1}); err != nil {
		t.Fatal(err)
	}
	if status := leader.Status(); status.State != Follower || status.Term != term+1 || status.Leader != None {
		t.Fatalf("Status() = %+v, want follower at term %d with no known leader", status, term+1)
	}
}

func TestClusterElectsExactlyOneLeader(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := int64(1); seed <= 20; seed++ {
			t.Run(fmt.Sprintf("size=%d/seed=%d", size, seed), func(t *testing.T) {
				nw := newNetwork(t, size, seed)
				nw.runUntil(200, func() bool { return nw.stableLeader() != None })
				leader := nw.stableLeader()
				term := nw.nodes[leader].Status().Term

				// With a healthy network the leader's heartbeats keep
				// everyone else from starting elections: nothing changes.
				for range 100 {
					nw.round()
				}
				if now := nw.stableLeader(); now != leader || nw.nodes[leader].Status().Term != term {
					t.Fatalf("leader changed on a healthy network: was %d at term %d, now %v",
						leader, term, nw.statuses())
				}
			})
		}
	}
}

func TestNewLeaderAfterLeaderIsCutOff(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			nw := newNetwork(t, 5, seed)
			nw.runUntil(200, func() bool { return nw.stableLeader() != None })
			oldLeader := nw.stableLeader()
			oldTerm := nw.nodes[oldLeader].Status().Term

			// Cut the leader off. The other four are a majority and elect a
			// new leader in a later term.
			var rest []NodeID
			for _, id := range nw.ids {
				if id != oldLeader {
					rest = append(rest, id)
				}
			}
			nw.partition([]NodeID{oldLeader}, rest)
			nw.runUntil(200, func() bool { return nw.stableLeader(rest...) != None })
			newLeader := nw.stableLeader(rest...)
			newTerm := nw.nodes[newLeader].Status().Term
			if newTerm <= oldTerm {
				t.Fatalf("new leader's term %d is not after the old term %d", newTerm, oldTerm)
			}
			// The old leader cannot hear anyone, so it still thinks it leads
			// its old term. That is expected: a stale leader can exist, but
			// only in an older term, so there is still one leader per term.
			if status := nw.nodes[oldLeader].Status(); status.State != Leader || status.Term != oldTerm {
				t.Fatalf("cut-off old leader = %+v, want leader of its old term %d", status, oldTerm)
			}

			// After healing, the old leader sees the newer term and steps down.
			nw.heal()
			nw.runUntil(200, func() bool { return nw.stableLeader() != None })
			if status := nw.nodes[oldLeader].Status(); status.State == Leader && status.Term == oldTerm {
				t.Fatalf("old leader did not step down: %+v", status)
			}
		})
	}
}

func TestMinorityCannotElectLeader(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			nw := newNetwork(t, 5, seed)
			minority, majority := []NodeID{1, 2}, []NodeID{3, 4, 5}
			nw.partition(minority, majority)
			for range 300 {
				nw.round()
				if leaders := nw.leaders(minority...); len(leaders) != 0 {
					t.Fatalf("minority elected %v: 2 of 5 votes is not a majority", leaders)
				}
			}
			if nw.stableLeader(majority...) == None {
				t.Fatalf("majority side has no leader: %v", nw.statuses())
			}
			// With PreVote the minority's elections never get past the
			// pre-vote, so its terms do not run ahead of the majority's.
			for _, id := range minority {
				if nw.nodes[id].Status().Term > nw.nodes[nw.stableLeader(majority...)].Status().Term {
					t.Fatalf("minority node %d raised its term to %d", id, nw.nodes[id].Status().Term)
				}
			}
		})
	}
}

// TestAtMostOneLeaderPerTerm is the election safety property (paper figure
// 3): in any term, at most one node becomes leader. It runs many random
// clusters with lost, delayed, and reordered messages and changing
// partitions, and records every (term, leader) pair ever observed.
func TestAtMostOneLeaderPerTerm(t *testing.T) {
	for seed := int64(1); seed <= 200; seed++ {
		nw := newNetwork(t, 5, seed)
		nw.dropRate = 0.1
		nw.delayRate = 0.2
		leaderOfTerm := make(map[uint64]NodeID)
		for round := range 400 {
			if round%50 == 0 {
				nw.randomPartition()
			}
			nw.round()
			for _, id := range nw.leaders() {
				term := nw.nodes[id].Status().Term
				if previous, ok := leaderOfTerm[term]; ok && previous != id {
					t.Fatalf("seed %d: term %d has two leaders, %d and %d", seed, term, previous, id)
				}
				leaderOfTerm[term] = id
			}
		}
		if len(leaderOfTerm) == 0 {
			t.Fatalf("seed %d: no leader was ever elected", seed)
		}
	}
}

// randomPartition splits the nodes into two random groups, or heals the
// network, each with equal chance.
func (nw *network) randomPartition() {
	if nw.rand.Intn(2) == 0 {
		nw.heal()
		return
	}
	var left, right []NodeID
	for _, id := range nw.ids {
		if nw.rand.Intn(2) == 0 {
			left = append(left, id)
		} else {
			right = append(right, id)
		}
	}
	nw.partition(left, right)
}
