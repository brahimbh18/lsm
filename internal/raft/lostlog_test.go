package raft

import (
	"fmt"
	"testing"
)

// TestFollowerThatLostItsLogCatchesUp wipes a follower's state while the
// leader knows how far its log matched. The follower comes back empty under
// the same ID (as when a node deletes its copy of a group and is later
// given that group again) and rejects appends because its log is too short.
// The leader must stop trusting the old match index and back up, to the
// first entry or to its snapshot, instead of resending the same append
// forever.
func TestFollowerThatLostItsLogCatchesUp(t *testing.T) {
	for _, compacted := range []bool{false, true} {
		for seed := int64(1); seed <= 10; seed++ {
			t.Run(fmt.Sprintf("compacted=%v/seed=%d", compacted, seed), func(t *testing.T) {
				nw := newNetwork(t, 3, seed)
				nw.runUntil(100, func() bool { return nw.stableLeader() != None })
				leader := nw.stableLeader()
				wiped := NodeID(1)
				if wiped == leader {
					wiped = 2
				}
				for index := range 20 {
					nw.nodes[leader].Propose(fmt.Appendf(nil, "cmd-%d", index))
				}
				last := nw.nodes[leader].Status().LastIndex
				nw.runUntil(50, func() bool { return nw.nodes[wiped].Status().LastIndex == last })
				if compacted {
					nw.runUntil(50, func() bool { return nw.nodes[leader].Status().Applied == last })
					nw.compact(leader)
					nw.round()
				}

				nw.storage[wiped] = &memoryStorage{}
				nw.start(wiped)
				before := nw.sent[MsgAppendEntries]
				nw.runUntil(200, func() bool { return nw.nodes[wiped].Status().LastIndex >= last })
				if got := nw.nodes[wiped].Status().LastIndex; got < last {
					t.Fatalf("wiped follower stuck at index %d of %d after %d appends",
						got, last, nw.sent[MsgAppendEntries]-before)
				}
			})
		}
	}
}
