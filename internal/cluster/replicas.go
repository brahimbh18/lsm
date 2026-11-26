package cluster

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"lsm/internal/client"
	"lsm/internal/raft"
	"lsm/internal/shard"
)

// manageReplicas keeps this node's data groups in line with the shard map,
// until the node stops:
//
//   - a shard that lists this node as a replica is started (from its
//     descriptor's Bootstrap voters, or from disk);
//   - a shard that no longer lists this node, and whose own Raft group no
//     longer counts this node as a member, is stopped and its data deleted.
//
// The second condition matters during a move: the map drops the old replica
// before the group removes it (the group still needs it until the new
// replica votes), so the group's own membership decides.
func (n *Node) manageReplicas() {
	defer n.background.Done()
	ticker := time.NewTicker(n.config.TickInterval)
	defer ticker.Stop()
	checks := 0
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		m, err := n.shardMap()
		if err != nil || len(m.Shards) == 0 {
			continue
		}
		// A node removed from the cluster stops receiving meta updates, so
		// its map stays stale; its own removal from the meta group says
		// that it should host nothing.
		meta := n.meta.node.Status()
		inCluster := slices.Contains(meta.Voters, n.config.ID) || slices.Contains(meta.Learners, n.config.ID)
		if inCluster && meta.Leader == raft.None {
			checks++
			if checks%50 == 0 && n.removedFromCluster(meta) {
				inCluster = false
			}
		}
		for _, descriptor := range m.Shards {
			hosted := n.group(descriptor.ID) != nil
			wanted := inCluster && slices.Contains(descriptor.Replicas, n.config.ID)
			switch {
			case wanted && !hosted:
				if _, err := n.startGroup(descriptor.ID, descriptor.Bootstrap); err != nil {
					n.config.Logf("cluster: start shard %d: %v", descriptor.ID, err)
				}
			case !wanted && hosted:
				// Drop the copy only once the group itself no longer counts
				// this node. A removed node may never hear of its removal
				// (the leader stops sending to it), so ask the leader.
				g := n.group(descriptor.ID)
				status := g.node.Status()
				member := slices.Contains(status.Voters, n.config.ID) || slices.Contains(status.Learners, n.config.ID)
				if member && status.State != raft.Leader {
					if voters, learners, err := n.groupMembers(descriptor); err == nil {
						member = slices.Contains(voters, n.config.ID) || slices.Contains(learners, n.config.ID)
					}
				}
				if !member {
					n.dropGroup(g)
				}
			}
		}
	}
}

// startGroup opens a data group (once) and makes it reachable.
func (n *Node) startGroup(id uint64, bootstrap []raft.NodeID) (*group, error) {
	n.groupsMu.Lock()
	defer n.groupsMu.Unlock()
	if g, ok := n.groups[id]; ok {
		return g, nil
	}
	if n.seeding[id] {
		return nil, fmt.Errorf("cluster: shard %d is being seeded by a split", id)
	}
	g, err := n.openGroup(id, bootstrap, nil)
	if err != nil {
		return nil, err
	}
	n.groups[id] = g
	n.config.Logf("cluster: node %d now hosts shard %d", n.config.ID, id)
	return g, nil
}

// dropGroup stops a data group this node no longer hosts and deletes it.
func (n *Node) dropGroup(g *group) {
	n.groupsMu.Lock()
	delete(n.groups, g.id)
	n.groupsMu.Unlock()
	if err := g.close(); err != nil {
		n.config.Logf("cluster: stop shard %d: %v", g.id, err)
	}
	if err := os.RemoveAll(g.dir); err != nil {
		n.config.Logf("cluster: delete shard %d: %v", g.id, err)
	}
	n.config.Logf("cluster: node %d no longer hosts shard %d", n.config.ID, g.id)
}

// openGroupsOnDisk restarts every data group found under groups/.
func (n *Node) openGroupsOnDisk() error {
	entries, err := os.ReadDir(filepath.Join(n.config.DataDir, "groups"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id, err := strconv.ParseUint(entry.Name(), 10, 64)
		if err != nil || !entry.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(n.groupDir(id), bootstrapFile)); err != nil {
			continue // never fully created
		}
		if _, err := n.startGroup(id, nil); err != nil {
			return err
		}
	}
	return nil
}

// shardMap returns the shard map from this node's copy of the meta group,
// re-reading it only when the meta group applied something new.
func (n *Node) shardMap() (shard.Map, error) {
	applied := n.meta.machine.Applied()
	n.mapMu.Lock()
	defer n.mapMu.Unlock()
	if n.mapApplied == applied && n.mapLoaded {
		return n.cachedMap, nil
	}
	m, err := shard.Read(n.meta.machine)
	if err != nil {
		return shard.Map{}, err
	}
	n.cachedMap, n.mapApplied, n.mapLoaded = m, applied, true
	return m, nil
}

// removedFromCluster asks the other nodes whether this node is still in the
// cluster. It is needed because a node usually never receives its own
// removal: the leader applies a membership change as soon as it appends it,
// and from then on stops sending to the removed node. Only the answer of a
// node that reports itself as the meta leader counts: a lagging node may not
// know yet that this node was added, and believing it would delete data.
func (n *Node) removedFromCluster(meta raft.Status) bool {
	for _, id := range append(slices.Clone(meta.Voters), meta.Learners...) {
		if id == n.config.ID {
			continue
		}
		addr, ok := n.addrs.clientAddr(id)
		if !ok {
			continue
		}
		c := client.New(addr)
		c.Timeout = 300 * time.Millisecond
		reply, err := c.Do("CLUSTER", "MEMBERS")
		if err != nil {
			continue
		}
		member, isLeader := false, false
		for line := range strings.SplitSeq(reply.Text, "\r\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			if fields[0] == fmt.Sprint(n.config.ID) {
				member = true
			}
			if fields[0] == fmt.Sprint(id) && fields[1] == "leader" {
				isLeader = true
			}
		}
		if isLeader {
			return !member
		}
	}
	return false
}
