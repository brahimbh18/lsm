package raft

import (
	"errors"
	"testing"
)

// answeredReads returns the ReadStates of the node's next Ready.
func (r *Raft) answeredReads() []ReadState {
	return r.Ready().ReadStates
}

func TestReadIndexOnlyOnLeader(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	if err := node.ReadIndex(1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on a follower: err = %v, want %v", err, ErrNotLeader)
	}
}

func TestSingleNodeReadIsConfirmedAtOnce(t *testing.T) {
	node := newNode(t, 1, 1)
	for node.Status().State != Leader {
		node.Tick()
	}
	node.Propose([]byte("x"))
	node.Ready()
	if err := node.ReadIndex(9); err != nil {
		t.Fatal(err)
	}
	states := node.answeredReads()
	if len(states) != 1 || states[0] != (ReadState{ID: 9, Index: 2, OK: true}) {
		t.Fatalf("ReadStates = %+v, want {9, 2, true}", states)
	}
}

func TestReadNeedsMajorityAcknowledgement(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leaderID := nw.stableLeader()
	leader := nw.nodes[leaderID]
	nw.runUntil(20, func() bool { return leader.Status().Commit == 1 })

	if err := leader.ReadIndex(5); err != nil {
		t.Fatal(err)
	}
	// Before any reply is delivered the read is not confirmed.
	rd := leader.Ready()
	if len(rd.ReadStates) != 0 {
		t.Fatalf("read confirmed before any follower answered: %+v", rd.ReadStates)
	}
	var round []Message
	for _, m := range rd.Messages {
		if m.Type == MsgAppendEntries {
			if m.ReadSeq == 0 {
				t.Fatalf("heartbeat for a read carries no ReadSeq: %v", m)
			}
			round = append(round, m)
		}
	}
	// One follower's answer makes a majority of 3 (with the leader).
	follower := nw.nodes[round[0].To]
	follower.Step(round[0])
	for _, reply := range follower.sent() {
		leader.Step(reply)
	}
	states := leader.answeredReads()
	if len(states) != 1 || !states[0].OK || states[0].ID != 5 || states[0].Index != 1 {
		t.Fatalf("ReadStates = %+v, want read 5 confirmed at index 1", states)
	}
}

func TestReadWaitsForTheLeadersFirstCommit(t *testing.T) {
	leader := newNode(t, 1, 1, 2, 3)
	leader.log, leader.term = logOf(1, 1), 1
	leader.becomeCandidate()
	leader.becomeLeader() // no-op at index 3, not committed yet
	leader.Ready()
	if err := leader.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	// A majority acknowledges the no-op: it commits, and only now does the
	// read get its round and index.
	leader.Step(Message{Type: MsgAppendEntriesResponse, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 3})
	rd := leader.Ready()
	if len(rd.ReadStates) != 0 {
		t.Fatalf("read confirmed without a heartbeat round: %+v", rd.ReadStates)
	}
	leader.Step(Message{Type: MsgAppendEntriesResponse, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 3, ReadSeq: leader.readSeq})
	states := leader.answeredReads()
	if len(states) != 1 || !states[0].OK || states[0].Index != 3 {
		t.Fatalf("ReadStates = %+v, want the read confirmed at index 3 (after the no-op)", states)
	}
}

func TestCutOffLeaderNeverConfirmsAReadAndFailsItOnStepDown(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leaderID := nw.stableLeader()
	leader := nw.nodes[leaderID]
	nw.runUntil(20, func() bool { return leader.Status().Commit == 1 })

	var rest []NodeID
	for _, id := range nw.ids {
		if id != leaderID {
			rest = append(rest, id)
		}
	}
	nw.partition([]NodeID{leaderID}, rest)
	if err := leader.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	for range 50 {
		nw.round()
		if len(leader.pendingReads) == 0 {
			t.Fatal("a cut-off leader confirmed a read")
		}
	}
	// A higher term reaches it: the read fails instead of hanging.
	leader.Step(Message{Type: MsgAppendEntries, From: rest[0], To: leaderID, Term: leader.Status().Term + 5})
	states := leader.answeredReads()
	if len(states) != 1 || states[0].OK {
		t.Fatalf("ReadStates after stepping down = %+v, want read 1 failed", states)
	}
}

// TestReadsAreLinearizableUnderFaults: whenever a read is confirmed, its
// index must be at least the highest index committed anywhere before the
// read was requested. Otherwise a client could miss a write that had
// already succeeded.
func TestReadsAreLinearizableUnderFaults(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		nw := newNetwork(t, 5, seed)
		nw.dropRate, nw.delayRate = 0.1, 0.2
		requiredIndex := map[uint64]uint64{} // read ID → committed index at request time
		nextID := uint64(1)
		confirmed := 0
		for round := range 300 {
			if round%40 == 0 {
				nw.randomPartition()
			}
			id := nw.ids[nw.rand.Intn(len(nw.ids))]
			switch {
			case !nw.down[id] && nw.rand.Intn(25) == 0:
				nw.crash(id)
			case nw.down[id] && nw.rand.Intn(5) == 0:
				nw.restart(id)
			}
			highest := uint64(0)
			for _, node := range nw.nodes {
				highest = max(highest, node.Status().Commit)
			}
			for _, leader := range nw.leaders() {
				if nw.rand.Intn(2) == 0 {
					nw.nodes[leader].Propose([]byte("w"))
				}
				if nw.rand.Intn(2) == 0 {
					requiredIndex[nextID] = highest
					nw.nodes[leader].ReadIndex(nextID)
					nextID++
				}
			}
			for _, state := range nw.round2() {
				if !state.OK {
					continue
				}
				confirmed++
				if state.Index < requiredIndex[state.ID] {
					t.Fatalf("seed %d: read %d confirmed at index %d, but index %d was already committed when it was requested",
						seed, state.ID, state.Index, requiredIndex[state.ID])
				}
			}
		}
		if confirmed == 0 {
			t.Fatalf("seed %d: no read was ever confirmed", seed)
		}
	}
}

// TestOldRoundEchoesDoNotConfirmANewerRead: a reply to read round 1 was
// sent before read 2 was requested, so it proves nothing about leadership
// at the time of read 2.
func TestOldRoundEchoesDoNotConfirmANewerRead(t *testing.T) {
	leader := newNode(t, 1, 1, 2, 3, 4, 5)
	leader.term = 1
	leader.becomeCandidate()
	leader.becomeLeader()
	leader.commit = 1 // pretend the no-op committed, so reads start rounds
	leader.Ready()

	leader.ReadIndex(1) // round 1
	round1 := leader.readSeq
	leader.ReadIndex(2) // round 2
	leader.Ready()
	for _, peer := range []NodeID{2, 3} {
		leader.Step(Message{Type: MsgAppendEntriesResponse, From: peer, To: 1, Term: leader.term,
			Success: true, MatchIndex: 1, ReadSeq: round1})
	}
	states := leader.answeredReads()
	if len(states) != 1 || states[0].ID != 1 {
		t.Fatalf("ReadStates = %+v, want only read 1 confirmed: echoes of round 1 say nothing about read 2", states)
	}
}
