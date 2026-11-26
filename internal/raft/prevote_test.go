package raft

import (
	"fmt"
	"testing"
)

func TestIsolatedNodeDoesNotDisruptTheLeaderWhenItReturns(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			nw := newNetwork(t, 5, seed)
			nw.runUntil(200, func() bool { return nw.stableLeader() != None })
			leader := nw.stableLeader()
			term := nw.nodes[leader].Status().Term
			isolated := NodeID(1)
			if isolated == leader {
				isolated = 2
			}
			var rest []NodeID
			for _, id := range nw.ids {
				if id != isolated {
					rest = append(rest, id)
				}
			}
			nw.partition([]NodeID{isolated}, rest)
			for range 200 { // 10+ election timeouts alone
				nw.round()
			}
			if got := nw.nodes[isolated].Status().Term; got != term {
				t.Fatalf("isolated node's term went from %d to %d: its elections should stop at the pre-vote", term, got)
			}
			nw.heal()
			for range 100 {
				nw.round()
			}
			if now := nw.stableLeader(); now != leader || nw.nodes[leader].Status().Term != term {
				t.Fatalf("leader %d (term %d) was disrupted by a returning node: now %v", leader, term, nw.statuses())
			}
		})
	}
}

func TestPreVoteIsDeniedWhileALeaderIsAlive(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 3})
	node.Ready()
	node.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: 4})
	if reply := node.sent(); len(reply) != 1 || reply[0].Granted {
		t.Fatalf("pre-vote right after a heartbeat: %v, want denied (leader stickiness)", reply)
	}
	if node.Status().Term != 3 {
		t.Fatalf("a pre-vote changed the term to %d", node.Status().Term)
	}
	// After an election timeout with no heartbeat, the leader may be dead.
	for range 2 * node.electionTick {
		node.Tick()
	}
	node.Ready()
	node.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: 4})
	if reply := node.sent(); len(reply) != 1 || !reply[0].Granted || reply[0].Term != 4 {
		t.Fatalf("pre-vote after the leader went quiet: %v, want granted for term 4", reply)
	}
	if node.Status().Term != 3 || node.Status().State != PreCandidate && node.Status().State != Follower {
		t.Fatalf("granting a pre-vote changed state: %+v", node.Status())
	}
}

func TestPreVoteRequiresAnUpToDateLog(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log, node.term = logOf(1, 2, 2), 2
	node.Step(Message{Type: MsgPreVote, From: 2, To: 1, Term: 3, LastLogIndex: 1, LastLogTerm: 1})
	if reply := node.sent(); reply[0].Granted {
		t.Fatal("pre-vote granted to a candidate missing our entries")
	}
}
