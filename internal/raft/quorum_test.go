package raft

import (
	"fmt"
	"testing"
)

func TestLeaderReportsWhetherAMajorityStillAnswers(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			nw := newNetwork(t, 3, seed)
			nw.runUntil(200, func() bool { return nw.stableLeader() != None })
			leader := nw.stableLeader()
			nw.runUntil(100, func() bool { return nw.nodes[leader].Status().QuorumActive })
			if !nw.nodes[leader].Status().QuorumActive {
				t.Fatal("a leader with every follower answering reports no active quorum")
			}
			for _, id := range nw.ids {
				if id != leader && nw.nodes[id].Status().QuorumActive {
					t.Fatalf("follower %d reports an active quorum", id)
				}
			}
			var rest []NodeID
			for _, id := range nw.ids {
				if id != leader {
					rest = append(rest, id)
				}
			}
			// Cut off, the old leader keeps leading but within two election
			// timeouts stops claiming a majority.
			nw.partition([]NodeID{leader}, rest)
			nw.runUntil(100, func() bool { return !nw.nodes[leader].Status().QuorumActive })
			if status := nw.nodes[leader].Status(); status.QuorumActive {
				t.Fatalf("an isolated leader still reports an active quorum: %+v", status)
			}
			nw.heal()
			nw.runUntil(300, func() bool {
				l := nw.stableLeader()
				return l != None && nw.nodes[l].Status().QuorumActive
			})
			if l := nw.stableLeader(); l == None || !nw.nodes[l].Status().QuorumActive {
				t.Fatal("after healing, no leader reports an active quorum")
			}
		})
	}
}
