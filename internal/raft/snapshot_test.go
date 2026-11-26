package raft

import (
	"fmt"
	"slices"
	"testing"
)

func TestCompactDropsAppliedEntries(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log, node.term, node.commit, node.applied = logOf(1, 1, 2, 2, 2), 2, 5, 4
	snapshot, err := node.Compact(3)
	if err != nil || snapshot.Index != 3 || snapshot.Term != 2 {
		t.Fatalf("Compact(3) = %+v, %v; want index 3 term 2", snapshot, err)
	}
	if node.lastIndex() != 5 || node.termAt(3) != 2 || node.termAt(4) != 2 || node.termAt(2) != 0 || len(node.log) != 2 {
		t.Fatalf("after Compact: last %d, terms %d %d %d, %d entries kept", node.lastIndex(),
			node.termAt(2), node.termAt(3), node.termAt(4), len(node.log))
	}
	if rd := node.Ready(); rd.Compacted == nil || rd.Compacted.Index != 3 {
		t.Fatalf("Ready.Compacted = %+v, want index 3", rd.Compacted)
	}
	if _, err := node.Compact(6); err == nil {
		t.Fatal("Compact past the applied index succeeded")
	}
	if snapshot, err := node.Compact(2); err != nil || snapshot.Index != 3 {
		t.Fatalf("Compact behind the compaction point = %+v, %v; want a no-op at 3", snapshot, err)
	}
}

func TestFollowerInstallsSnapshotAndKeepsAMatchingSuffix(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log, node.term = logOf(1, 1, 2, 2, 2), 2
	node.Ready()
	node.Step(Message{Type: MsgSnapshot, From: 2, To: 1, Term: 3, Snapshot: &Snapshot{Index: 4, Term: 2, Voters: []NodeID{1, 2, 3}, Data: []byte("state")}})
	rd := node.Ready()
	if rd.Snapshot == nil || string(rd.Snapshot.Data) != "state" {
		t.Fatalf("Ready.Snapshot = %+v, want the snapshot to restore", rd.Snapshot)
	}
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 5 {
		t.Fatalf("Ready.Entries = %+v, want the matching suffix (entry 5)", rd.Entries)
	}
	if status := node.Status(); status.Commit != 4 || status.Applied != 4 || status.SnapshotIndex != 4 || status.LastIndex != 5 {
		t.Fatalf("Status = %+v, want commit/applied/snapshot 4, last 5", status)
	}
	if len(rd.Messages) != 1 || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != 4 {
		t.Fatalf("reply = %v, want success with MatchIndex 4", rd.Messages)
	}
}

func TestFollowerReplacesItsLogWhenTheSnapshotDisagrees(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log, node.term = logOf(1, 1, 1), 1
	node.Step(Message{Type: MsgSnapshot, From: 2, To: 1, Term: 3, Snapshot: &Snapshot{Index: 5, Term: 3, Voters: []NodeID{1, 2, 3}}})
	if rd := node.Ready(); rd.Snapshot == nil || len(rd.Entries) != 0 || node.lastIndex() != 5 {
		t.Fatalf("after a snapshot past the log: entries %+v, last %d; want an empty log at 5", rd.Entries, node.lastIndex())
	}
}

func TestOldSnapshotIsIgnored(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	appendTo(t, node, 1, 0, 0, logOf(1, 1, 1))
	node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, Commit: 3})
	node.Ready()
	node.Step(Message{Type: MsgSnapshot, From: 2, To: 1, Term: 1, Snapshot: &Snapshot{Index: 2, Term: 1, Voters: []NodeID{1, 2, 3}}})
	if rd := node.Ready(); rd.Snapshot != nil || node.lastIndex() != 3 {
		t.Fatalf("a snapshot behind the commit index was installed: %+v", rd.Snapshot)
	}
}

func TestAppendBelowTheCompactionPointIsAccepted(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log, node.term, node.commit, node.applied = logOf(1, 1, 1, 1), 1, 4, 4
	node.Compact(3)
	node.Ready()
	// The leader still thinks we need entries 2..5; 2..3 are compacted here.
	reply := appendTo(t, node, 1, 1, 1, logOf(1, 1, 1, 1, 1)[1:])
	if !reply.Success || reply.MatchIndex != 5 || node.lastIndex() != 5 {
		t.Fatalf("reply = %v, last %d; want success up to 5", reply, node.lastIndex())
	}
}

func TestLeaderSendsSnapshotToAFollowerThatFellBehind(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leaderID := nw.stableLeader()
	lagging := NodeID(1)
	if lagging == leaderID {
		lagging = 2
	}
	var rest []NodeID
	for _, id := range nw.ids {
		if id != lagging {
			rest = append(rest, id)
		}
	}
	nw.partition([]NodeID{lagging}, rest)
	for index := range 30 {
		nw.nodes[leaderID].Propose(fmt.Appendf(nil, "cmd-%d", index))
	}
	nw.runUntil(50, func() bool { return nw.nodes[leaderID].Status().Applied == nw.nodes[leaderID].Status().LastIndex })
	nw.compact(leaderID)
	nw.round() // the Ready with the compaction is saved

	// The follower can hear the leader but its replies are lost, as when a
	// large snapshot takes a long time: the leader must not resend the
	// snapshot on every heartbeat (30 rounds = 30 heartbeats).
	nw.heal()
	nw.blocked[lagging] = map[NodeID]bool{leaderID: true}
	before := nw.sent[MsgSnapshot]
	for range 30 {
		nw.round()
	}
	if resent := nw.sent[MsgSnapshot] - before; resent > 4 {
		t.Fatalf("%d snapshots in 30 heartbeats without a reply; want one per election timeout", resent)
	}
	nw.heal()
	before = nw.sent[MsgSnapshot]
	for range 100 {
		nw.round()
		if slices.Equal(nw.machines[lagging], nw.machines[leaderID]) && len(nw.machines[lagging]) == 30 {
			break
		}
	}
	if !slices.Equal(nw.machines[lagging], nw.machines[leaderID]) || len(nw.machines[lagging]) != 30 {
		t.Fatalf("lagging follower has %d commands, leader %d", len(nw.machines[lagging]), len(nw.machines[leaderID]))
	}
	if status := nw.nodes[lagging].Status(); status.SnapshotIndex == 0 {
		t.Fatal("the follower caught up without installing a snapshot")
	}
	// Keep running a while: a correct leader sends no more snapshots once
	// the follower has one.
	for range 50 {
		nw.round()
	}
	if snapshots := nw.sent[MsgSnapshot] - before; snapshots > 3 {
		t.Fatalf("%d snapshots sent; the leader should not resend one every heartbeat", snapshots)
	}
}

// TestSafetyWithSnapshotsAndCrashes adds random compaction to the crash
// test: nodes compact their logs at random moments, so followers that fall
// behind must catch up from snapshots, including after restarts. At the end
// every node's state machine must hold exactly the same commands.
func TestSafetyWithSnapshotsAndCrashes(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := int64(1); seed <= 60; seed++ {
			nw := newNetwork(t, size, seed)
			nw.dropRate, nw.delayRate = 0.05, 0.2
			committed := newCommitLog()
			proposals := 0
			for round := range 400 {
				if round%40 == 0 {
					nw.randomPartition()
				}
				id := nw.ids[nw.rand.Intn(len(nw.ids))]
				switch {
				case !nw.down[id] && nw.rand.Intn(25) == 0:
					nw.crash(id)
				case nw.down[id] && nw.rand.Intn(5) == 0:
					nw.restart(id)
				case !nw.down[id] && nw.rand.Intn(8) == 0:
					nw.compact(id)
				}
				for _, leader := range nw.leaders() {
					if nw.rand.Intn(2) == 0 {
						proposals++
						nw.nodes[leader].Propose(fmt.Appendf(nil, "p%d", proposals))
					}
				}
				nw.round()
				if err := committed.check(nw); err != nil {
					t.Fatalf("size %d seed %d round %d: %v", size, seed, round, err)
				}
			}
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
				for _, id := range nw.ids {
					if nw.nodes[id].Status().Applied != nw.nodes[leader].Status().LastIndex {
						return false
					}
				}
				return true
			})
			want := nw.machines[nw.ids[0]]
			for _, id := range nw.ids[1:] {
				if !slices.Equal(nw.machines[id], want) {
					t.Fatalf("size %d seed %d: node %d's state machine has %d commands, node %d's has %d",
						size, seed, id, len(nw.machines[id]), nw.ids[0], len(want))
				}
			}
		}
	}
}
