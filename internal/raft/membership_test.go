package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// settle runs until one leader is followed by every member of its group and
// has committed and applied its whole log; nodes outside the group are
// ignored (they never hear from the leader).
func (nw *network) settle(rounds int) NodeID {
	nw.t.Helper()
	var leader NodeID
	nw.runUntil(rounds, func() bool {
		leaders := nw.leaders()
		if len(leaders) != 1 {
			return false
		}
		leader = leaders[0]
		status := nw.nodes[leader].Status()
		if nw.stableLeader(append(status.Voters, status.Learners...)...) != leader {
			return false
		}
		return status.Commit == status.LastIndex && status.Applied == status.Commit
	})
	return leader
}

func votersOf(nw *network, id NodeID) []NodeID { return nw.nodes[id].Status().Voters }

func TestNodeOutsideTheGroupNeverCampaigns(t *testing.T) {
	node := newNode(t, 4, 1, 2, 3)
	for range 100 {
		node.Tick()
	}
	if status := node.Status(); status.State != Follower || status.Term != 0 || len(node.sent()) != 0 {
		t.Fatalf("a node outside the group campaigned: %+v", status)
	}
}

func TestConfChangeRules(t *testing.T) {
	nw := newNetworkWithVoters(t, 5, []NodeID{1, 2, 3}, 1)
	leaderID := nw.settle(200)
	leader := nw.nodes[leaderID]
	if _, err := nw.nodes[leaderID%3+1].ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4}); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("change on a follower: %v, want %v", err, ErrNotLeader)
	}
	if _, err := leader.ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 5}); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("second change while one is pending: %v, want %v", err, ErrConfChangePending)
	}
	for _, bad := range []ConfChange{
		{Type: ConfRemove, Node: 9}, {Type: ConfAddVoter, Node: leaderID}, {Type: ConfChangeType(99), Node: 5},
	} {
		nw.settle(100)
		if _, err := leader.ProposeConfChange(bad); err == nil {
			t.Errorf("invalid change %+v accepted", bad)
		}
	}
}

func TestConfChangeWaitsForTheLeadersFirstCommit(t *testing.T) {
	leader := newNode(t, 1, 1, 2, 3)
	leader.term = 1
	leader.becomeCandidate()
	leader.becomeLeader() // its no-op is not committed yet
	if _, err := leader.ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4}); !errors.Is(err, ErrConfChangeNotReady) {
		t.Fatalf("change before the first commit of the term: %v, want %v", err, ErrConfChangeNotReady)
	}
}

func TestLearnerCatchesUpAndIsPromoted(t *testing.T) {
	nw := newNetworkWithVoters(t, 4, []NodeID{1, 2, 3}, 2)
	leaderID := nw.settle(200)
	for index := range 20 {
		nw.nodes[leaderID].Propose(fmt.Appendf(nil, "before-%d", index))
	}
	nw.settle(100)
	if _, err := nw.nodes[leaderID].ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4}); err != nil {
		t.Fatal(err)
	}
	nw.runUntil(200, func() bool {
		for _, id := range nw.ids {
			if !slices.Equal(votersOf(nw, id), []NodeID{1, 2, 3, 4}) {
				return false
			}
		}
		return true
	})
	if !slices.Equal(nw.machines[4], nw.machines[leaderID]) || len(nw.machines[4]) != 20 {
		t.Fatalf("new node applied %d commands, leader %d", len(nw.machines[4]), len(nw.machines[leaderID]))
	}
	// Four voters: a majority is 3, so one node may fail.
	other := NodeID(1)
	if other == leaderID {
		other = 2
	}
	nw.crash(other)
	index, _ := nw.nodes[leaderID].Propose([]byte("with 3 of 4"))
	nw.runUntil(100, func() bool { return nw.nodes[leaderID].Status().Commit >= index })
}

func TestLearnerDoesNotCountTowardCommit(t *testing.T) {
	nw := newNetworkWithVoters(t, 4, []NodeID{1, 2, 3}, 3)
	leaderID := nw.settle(200)
	// Make 4 a learner but keep it cut off from promotion by partitioning
	// the leader with it, away from the other two voters.
	nw.nodes[leaderID].ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4})
	nw.settle(100)
	var others []NodeID
	for _, id := range []NodeID{1, 2, 3} {
		if id != leaderID {
			others = append(others, id)
		}
	}
	nw.partition([]NodeID{leaderID, 4}, others)
	index, _ := nw.nodes[leaderID].Propose([]byte("x"))
	for range 50 {
		nw.round()
	}
	if commit := nw.nodes[leaderID].Status().Commit; commit >= index {
		t.Fatalf("committed with the leader and a learner: %d of 3 voters", 1)
	}
}

func TestRemovedVotersShrinkTheQuorum(t *testing.T) {
	nw := newNetwork(t, 5, 4)
	leaderID := nw.settle(200)
	var removed []NodeID
	for _, id := range nw.ids {
		if id != leaderID && len(removed) < 2 {
			removed = append(removed, id)
		}
	}
	for _, id := range removed {
		if _, err := nw.nodes[leaderID].ProposeConfChange(ConfChange{Type: ConfRemove, Node: id}); err != nil {
			t.Fatal(err)
		}
		nw.settle(100)
	}
	if voters := votersOf(nw, leaderID); len(voters) != 3 {
		t.Fatalf("voters = %v, want 3 after removing 2 of 5", voters)
	}
	// Three voters left: crashing one of them (and both removed nodes)
	// still leaves a majority of the new group.
	for _, id := range removed {
		nw.crash(id)
	}
	for _, id := range nw.ids {
		if id != leaderID && !slices.Contains(removed, id) {
			nw.crash(id)
			break
		}
	}
	index, _ := nw.nodes[leaderID].Propose([]byte("with 2 of 3"))
	nw.runUntil(100, func() bool { return nw.nodes[leaderID].Status().Commit >= index })
}

func TestLeaderRemovingItselfStepsDown(t *testing.T) {
	nw := newNetwork(t, 3, 5)
	oldLeader := nw.settle(200)
	if _, err := nw.nodes[oldLeader].ProposeConfChange(ConfChange{Type: ConfRemove, Node: oldLeader}); err != nil {
		t.Fatal(err)
	}
	var rest []NodeID
	for _, id := range nw.ids {
		if id != oldLeader {
			rest = append(rest, id)
		}
	}
	nw.runUntil(300, func() bool {
		leaders := nw.leaders(rest...)
		return len(leaders) == 1 && !slices.Contains(votersOf(nw, leaders[0]), oldLeader)
	})
	for range 100 {
		nw.round()
		if nw.nodes[oldLeader].Status().State != Follower {
			t.Fatalf("removed node is %v, want an idle follower", nw.nodes[oldLeader].Status().State)
		}
	}
}

func TestMembershipSurvivesCompactionAndRestart(t *testing.T) {
	nw := newNetworkWithVoters(t, 4, []NodeID{1, 2, 3}, 6)
	leaderID := nw.settle(200)
	nw.nodes[leaderID].ProposeConfChange(ConfChange{Type: ConfAddLearner, Node: 4})
	nw.runUntil(300, func() bool { return slices.Equal(votersOf(nw, leaderID), []NodeID{1, 2, 3, 4}) })
	nw.settle(100)
	for _, id := range nw.ids {
		nw.compact(id) // the change entries are compacted away
	}
	nw.round()
	for _, id := range nw.ids {
		nw.crash(id)
		nw.restart(id)
		if voters := votersOf(nw, id); !slices.Equal(voters, []NodeID{1, 2, 3, 4}) {
			t.Fatalf("node %d restarted with voters %v, want [1 2 3 4] (from its snapshot)", id, voters)
		}
	}
}

// TestSafetyUnderMembershipChanges adds random membership changes (adding,
// promoting via auto-promotion, removing) to crashes, partitions, message
// loss, and compaction, and checks one leader per term and State Machine
// Safety throughout.
func TestSafetyUnderMembershipChanges(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		nw := newNetworkWithVoters(t, 6, []NodeID{1, 2, 3}, seed)
		nw.dropRate, nw.delayRate = 0.05, 0.2
		committed := newCommitLog()
		leaderOfTerm := map[uint64]NodeID{}
		for round := range 500 {
			if round%50 == 0 {
				nw.randomPartition()
			}
			id := nw.ids[nw.rand.Intn(len(nw.ids))]
			switch {
			case !nw.down[id] && nw.rand.Intn(30) == 0:
				nw.crash(id)
			case nw.down[id] && nw.rand.Intn(5) == 0:
				nw.restart(id)
			case !nw.down[id] && nw.rand.Intn(10) == 0:
				nw.compact(id)
			}
			for _, leader := range nw.leaders() {
				node := nw.nodes[leader]
				node.Propose([]byte(fmt.Sprint("p", round)))
				if nw.rand.Intn(10) == 0 {
					target := nw.ids[nw.rand.Intn(len(nw.ids))]
					change := ConfChange{Type: ConfAddLearner, Node: target}
					if node.isMember(target) && len(node.voters) > 2 {
						change.Type = ConfRemove
					}
					_, _ = node.ProposeConfChange(change)
				}
			}
			nw.round()
			for _, leader := range nw.leaders() {
				term := nw.nodes[leader].Status().Term
				if previous, ok := leaderOfTerm[term]; ok && previous != leader {
					t.Fatalf("seed %d round %d: two leaders in term %d: %d and %d", seed, round, term, previous, leader)
				}
				leaderOfTerm[term] = leader
			}
			if err := committed.check(nw); err != nil {
				t.Fatalf("seed %d round %d: %v", seed, round, err)
			}
		}
	}
}
