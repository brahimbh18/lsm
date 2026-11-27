package cluster

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"lsm/internal/raft"
)

// placement reports whether the cluster has settled: every shard has want
// replicas on running nodes, each shard's group (as its leader sees it)
// has exactly the map's replicas as voters, and node loads differ by at
// most one. It also returns the load per node.
func (c *testCluster) placement(nodes []raft.NodeID, want int) (bool, map[raft.NodeID]int) {
	var m = c.waitForShards(1, 5*time.Second)
	load := map[raft.NodeID]int{}
	for _, id := range nodes {
		load[id] = 0
	}
	for _, descriptor := range m.Shards {
		if len(descriptor.Replicas) != want {
			return false, load
		}
		var leader *raftnodeStatus
		for _, id := range descriptor.Replicas {
			if _, ok := load[id]; !ok {
				return false, load
			}
			load[id]++
			if node := c.nodes[id]; node != nil {
				if g := node.Shard(descriptor.ID); g != nil && g.Status().State == raft.Leader {
					status := raftnodeStatus{voters: g.Status().Voters, learners: g.Status().Learners}
					leader = &status
				}
			}
		}
		if leader == nil || len(leader.learners) != 0 ||
			!slices.Equal(leader.voters, slices.Sorted(slices.Values(descriptor.Replicas))) {
			return false, load
		}
	}
	most, least := 0, 1<<30
	for _, count := range load {
		most, least = max(most, count), min(least, count)
	}
	return most-least <= 1, load
}

type raftnodeStatus struct {
	voters, learners []raft.NodeID
}

func (c *testCluster) waitPlacement(nodes []raft.NodeID, want int, timeout time.Duration) map[raft.NodeID]int {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		settled, load := c.placement(nodes, want)
		if settled {
			return load
		}
		if time.Now().After(deadline) {
			m := c.waitForShards(1, time.Second)
			for _, descriptor := range m.Shards {
				line := fmt.Sprintf("shard %d map=%v:", descriptor.ID, descriptor.Replicas)
				for id, node := range c.nodes {
					if g := node.Shard(descriptor.ID); g != nil {
						st := g.Status()
						running := "running"
						select {
						case <-node.group(descriptor.ID).node.Done():
							running = "STOPPED"
						default:
						}
						line += fmt.Sprintf(" n%d(%s t%d L%d v%v l%v last=%d commit=%d %s)", id, st.State, st.Term,
							st.Leader, st.Voters, st.Learners, st.LastIndex, st.Commit, running)
					}
				}
				c.t.Log(line)
			}
			c.t.Fatalf("placement did not settle: load %v", load)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNewNodeGetsReplicasAndRemovedNodeLosesThem(t *testing.T) {
	c := newSplittingCluster(t, 3, 30)
	// Node 4 exists in the address lists but starts outside the cluster.
	c.ids = append(c.ids, 4)
	c.raftAddrs[4], c.clientAddrs[4] = freeAddr(t), freeAddr(t)
	cl := c.client()
	for index := range 200 {
		if err := cl.Set(fmt.Sprintf("key-%04d", index), fmt.Sprint("v", index)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitForShards(4, 30*time.Second)
	c.waitPlacement([]raft.NodeID{1, 2, 3}, 3, 30*time.Second)

	// Add node 4: it receives replicas until the load is even.
	node, err := Start(Config{ID: 4, RaftAddrs: c.raftAddrs, ClientAddrs: c.clientAddrs,
		RaftListen: c.raftAddrs[4], ClientListen: c.clientAddrs[4], Join: true,
		DataDir: c.dir + "/4", TickInterval: 5 * time.Millisecond, SplitKeys: c.splitKeys, Logf: testLogf(c.t)})
	if err != nil {
		t.Fatal(err)
	}
	c.nodes[4] = node
	if ready, _ := node.Ready(); ready {
		t.Fatal("a joining node reports ready before CLUSTER ADD")
	}
	if reply := doFollowingRedirects(t, c.clientAddrs[1], "CLUSTER", "ADD", "4", c.raftAddrs[4], c.clientAddrs[4]); reply != "+OK" {
		t.Fatalf("CLUSTER ADD = %q", reply)
	}
	waitReady(t, node, true, 10*time.Second)
	load := c.waitPlacement([]raft.NodeID{1, 2, 3, 4}, 3, 60*time.Second)
	if load[4] == 0 {
		t.Fatalf("node 4 got no replicas: load %v", load)
	}
	t.Logf("after adding node 4: load %v", load)
	check := func(when string) {
		t.Helper()
		cl := c.client()
		for index := range 200 {
			value, ok, err := cl.Get(fmt.Sprintf("key-%04d", index))
			if err != nil || !ok || value != fmt.Sprint("v", index) {
				t.Fatalf("%s: Get key-%04d = %q, %v, %v", when, index, value, ok, err)
			}
		}
	}
	check("after adding node 4")

	// Remove node 2: its replicas move to the others, and it deletes them.
	if reply := doFollowingRedirects(t, c.clientAddrs[1], "CLUSTER", "REMOVE", "2"); reply != "+OK" {
		t.Fatalf("CLUSTER REMOVE = %q", reply)
	}
	c.waitPlacement([]raft.NodeID{1, 3, 4}, 3, 60*time.Second)
	deadline := time.Now().Add(20 * time.Second)
	for len(c.nodes[2].hostedGroups()) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("removed node 2 still hosts %d shards", len(c.nodes[2].hostedGroups()))
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.stop(2)
	check("after removing node 2")
}
