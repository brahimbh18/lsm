package cluster

import (
	"fmt"
	"testing"
	"time"

	"lsm/internal/client"
	"lsm/internal/raft"
	"lsm/internal/shard"
)

func newSplittingCluster(t *testing.T, size, splitKeys int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}, splitKeys: splitKeys}
	for id := raft.NodeID(1); id <= raft.NodeID(size); id++ {
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) client() *client.Client {
	var seeds []string
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			seeds = append(seeds, c.clientAddrs[id])
		}
	}
	return client.New(seeds...)
}

// waitForShards waits until every running node's copy of the map has at
// least n shards and is valid, and returns it.
func (c *testCluster) waitForShards(n int, timeout time.Duration) shard.Map {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var m shard.Map
		agreed := true
		for _, node := range c.nodes {
			mine, err := node.shardMap()
			if err != nil || len(mine.Shards) < n || mine.Validate() != nil {
				agreed = false
				break
			}
			m = mine
		}
		if agreed {
			return m
		}
		time.Sleep(20 * time.Millisecond)
	}
	for id, node := range c.nodes {
		mine, err := node.shardMap()
		c.t.Logf("node %d: %d shards, err %v, validate %v", id, len(mine.Shards), err, mine.Validate())
	}
	c.t.Fatalf("the shard map did not reach %d valid shards", n)
	return shard.Map{}
}

func TestShardsSplitAndEveryKeyStaysReachable(t *testing.T) {
	c := newSplittingCluster(t, 3, 40)
	cl := c.client()
	for index := range 300 {
		if err := cl.Set(fmt.Sprintf("key-%04d", index), fmt.Sprint("v", index)); err != nil {
			t.Fatalf("Set key-%04d: %v", index, err)
		}
	}
	m := c.waitForShards(6, 30*time.Second) // children of splits split again
	t.Logf("%d shards after 300 keys with a 40-key split limit", len(m.Shards))
	for index := range 300 {
		value, ok, err := cl.Get(fmt.Sprintf("key-%04d", index))
		if err != nil || !ok || value != fmt.Sprint("v", index) {
			t.Fatalf("Get key-%04d = %q, %v, %v", index, value, ok, err)
		}
	}
	// Every replica of every shard holds exactly the keys of its range.
	deadline := time.Now().Add(10 * time.Second)
	for {
		m = c.waitForShards(len(m.Shards), time.Second)
		problem := ""
		total := 0
		for _, descriptor := range m.Shards {
			for _, id := range descriptor.Replicas {
				g := c.nodes[id].group(descriptor.ID)
				if g == nil {
					problem = fmt.Sprintf("node %d does not host shard %d", id, descriptor.ID)
					break
				}
				keys := 0
				g.machine.Scan(nil, nil, func(key, _ []byte) error {
					if !descriptor.Contains(key) {
						problem = fmt.Sprintf("node %d's shard %d holds %q outside its range", id, descriptor.ID, key)
					}
					keys++
					return nil
				})
				if id == descriptor.Replicas[0] {
					total += keys
				}
			}
		}
		if problem == "" && total == 300 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not converge: %s (%d keys in the first replicas)", problem, total)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// And after restarting everything.
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	for index := 0; index < 300; index += 7 {
		if value, ok, err := cl.Get(fmt.Sprintf("key-%04d", index)); err != nil || !ok || value != fmt.Sprint("v", index) {
			t.Fatalf("after restart: Get key-%04d = %q, %v, %v", index, value, ok, err)
		}
	}
}
