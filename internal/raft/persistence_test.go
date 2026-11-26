package raft

import (
	"fmt"
	"slices"
	"testing"
)

func TestVoteIsInTheSameReadyAsItsReply(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.Ready()
	if err := node.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 5}); err != nil {
		t.Fatal(err)
	}
	rd := node.Ready()
	if !rd.HardStateChanged || rd.HardState.Term != 5 || rd.HardState.Vote != 2 {
		t.Fatalf("Ready.HardState = %+v (changed %t), want term 5 vote 2", rd.HardState, rd.HardStateChanged)
	}
	if len(rd.Messages) != 1 || !rd.Messages[0].Granted {
		t.Fatalf("Ready.Messages = %v, want the granted vote", rd.Messages)
	}
	// Saving the HardState before sending the reply is the caller's job;
	// what matters here is that both come out together, so it can.
	if node.HasReady() {
		t.Fatal("HasReady after Ready with nothing new")
	}
}

func TestReadyReportsEntriesToSaveFromTheFirstChange(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	appendTo(t, node, 1, 0, 0, logOf(1, 1, 1)) // log is now [1 1 1], already saved

	// A new leader replaces entries 2..3 with one entry of term 2.
	if err := node.Step(Message{Type: MsgAppendEntries, From: 3, To: 1, Term: 2,
		PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{{Term: 2, Index: 2}}}); err != nil {
		t.Fatal(err)
	}
	rd := node.Ready()
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 2 || rd.Entries[0].Term != 2 {
		t.Fatalf("Ready.Entries = %+v, want just the new entry 2 (storage drops 2.. and saves it)", rd.Entries)
	}
}

func TestRestartKeepsTheVote(t *testing.T) {
	storage := &memoryStorage{}
	node := newNode(t, 1, 1, 2, 3)
	node.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 5})
	if err := storage.save(node.Ready()); err != nil {
		t.Fatal(err)
	}

	// Crash and restart from storage. Node 3 asks for a vote in the same
	// term: forgetting the vote for 2 would allow two leaders in term 5.
	restarted, err := New(Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1,
		HardState: storage.hardState, Entries: storage.entries})
	if err != nil {
		t.Fatal(err)
	}
	restarted.Step(Message{Type: MsgRequestVote, From: 3, To: 1, Term: 5})
	if reply := restarted.sent(); len(reply) != 1 || reply[0].Granted {
		t.Fatalf("after restart: reply = %v, want the vote denied (already voted for 2 in term 5)", reply)
	}
}

func TestRestartRestoresLogCommitAndReappliesFromApplied(t *testing.T) {
	entries := logOf(1, 1, 2, 2)
	node, err := New(Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1,
		HardState: HardState{Term: 3, Vote: 2, Commit: 3}, Entries: entries, Applied: 1})
	if err != nil {
		t.Fatal(err)
	}
	status := node.Status()
	if status.State != Follower || status.Term != 3 || status.LastIndex != 4 || status.Commit != 3 {
		t.Fatalf("Status() = %+v, want follower, term 3, 4 entries, commit 3", status)
	}
	// Entries 2..3 are committed but not yet applied: handed out again.
	applied := node.committed()
	if got := []uint64{applied[0].Index, applied[1].Index}; len(applied) != 2 || !slices.Equal(got, []uint64{2, 3}) {
		t.Fatalf("re-applied %+v, want entries 2 and 3", applied)
	}
}

func TestNewRejectsInconsistentSavedState(t *testing.T) {
	base := Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1}
	for _, test := range []struct {
		name      string
		hardState HardState
		entries   []Entry
		applied   uint64
	}{
		{"commit past log", HardState{Term: 1, Commit: 3}, logOf(1, 1), 0},
		{"applied past commit", HardState{Term: 1, Commit: 1}, logOf(1, 1), 2},
		{"entry term after saved term", HardState{Term: 1}, logOf(1, 2), 0},
		{"terms going down", HardState{Term: 3}, logOf(2, 1), 0},
		{"gap in indexes", HardState{Term: 1}, []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 3}}, 0},
	} {
		config := base
		config.HardState, config.Entries, config.Applied = test.hardState, test.entries, test.applied
		if _, err := New(config); err == nil {
			t.Errorf("%s: New succeeded, want an error", test.name)
		}
	}
}

func TestRestartedLeaderComesBackAsFollower(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leader := nw.stableLeader()
	term := nw.nodes[leader].Status().Term
	nw.crash(leader)
	nw.restart(leader)
	if status := nw.nodes[leader].Status(); status.State != Follower || status.Term != term {
		t.Fatalf("restarted leader = %+v, want follower in its saved term %d", status, term)
	}
}

// TestSafetyUnderCrashes is TestSafetyUnderFaults with crashes: nodes stop
// at random moments, losing everything in memory, and restart from what
// they saved. Any state the protocol forgot to save (a vote, an accepted
// entry) shows up as two leaders in a term or two different entries applied
// at the same index.
func TestSafetyUnderCrashes(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := int64(1); seed <= 100; seed++ {
			nw := newNetwork(t, size, seed)
			nw.dropRate, nw.delayRate = 0.05, 0.2
			committed := newCommitLog()
			leaderOfTerm := make(map[uint64]NodeID)
			proposals := 0
			for round := range 400 {
				if round%40 == 0 {
					nw.randomPartition()
				}
				// Crash a running node, or restart a crashed one.
				id := nw.ids[nw.rand.Intn(len(nw.ids))]
				switch {
				case !nw.down[id] && nw.rand.Intn(20) == 0:
					nw.crash(id)
				case nw.down[id] && nw.rand.Intn(5) == 0:
					nw.restart(id)
				}
				for _, id := range nw.leaders() {
					if nw.rand.Intn(3) == 0 {
						proposals++
						if _, err := nw.nodes[id].Propose(fmt.Appendf(nil, "p%d", proposals)); err != nil {
							t.Fatal(err)
						}
					}
				}
				nw.round()
				for _, id := range nw.leaders() {
					term := nw.nodes[id].Status().Term
					if previous, ok := leaderOfTerm[term]; ok && previous != id {
						t.Fatalf("size %d seed %d round %d: term %d has two leaders, %d and %d",
							size, seed, round, term, previous, id)
					}
					leaderOfTerm[term] = id
				}
				if err := committed.check(nw); err != nil {
					t.Fatalf("size %d seed %d round %d: %v", size, seed, round, err)
				}
			}
			// Restart everyone, heal, and check that the cluster recovers and
			// every node applies everything the final leader committed.
			for _, id := range nw.ids {
				if nw.down[id] {
					nw.restart(id)
				}
			}
			nw.heal()
			nw.dropRate, nw.delayRate = 0, 0
			nw.runUntil(400, func() bool {
				leader := nw.stableLeader()
				if leader == None {
					return false
				}
				last := nw.nodes[leader].Status().LastIndex
				for _, node := range nw.nodes {
					if node.Status().Commit != last {
						return false
					}
				}
				return true
			})
			if err := committed.check(nw); err != nil {
				t.Fatalf("size %d seed %d after recovery: %v", size, seed, err)
			}
		}
	}
}
