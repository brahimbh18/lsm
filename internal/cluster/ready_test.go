package cluster

import (
	"testing"
	"time"

	"lsm/internal/raft"
)

func waitReady(t *testing.T, node *Node, want bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ready, reason := node.Ready()
		if ready == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Ready() = %v (%s), want %v", ready, reason, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReadyFollowsTheNodesAbilityToServe(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, id := range c.ids {
		waitReady(t, c.nodes[id], true, 10*time.Second)
	}
	// Cut the meta leader off from the majority: although it goes on
	// believing it leads, it stops being ready. (A follower cut off is the
	// easier case: it soon knows no leader.)
	leader := c.nodes[c.ids[0]].Raft().Status().Leader
	var others []raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			others = append(others, id)
		}
	}
	for _, id := range others {
		c.stop(id)
	}
	waitReady(t, c.nodes[leader], false, 10*time.Second)
	// And is ready again once a majority is back.
	c.start(others[0])
	waitReady(t, c.nodes[leader], true, 10*time.Second)
}

func TestIsolatedFollowerIsNotReady(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, id := range c.ids {
		waitReady(t, c.nodes[id], true, 10*time.Second)
	}
	leader := c.nodes[c.ids[0]].Raft().Status().Leader
	follower := c.ids[0]
	if follower == leader {
		follower = c.ids[1]
	}
	for _, id := range c.ids {
		if id != follower {
			c.stop(id)
		}
	}
	waitReady(t, c.nodes[follower], false, 10*time.Second)
}
