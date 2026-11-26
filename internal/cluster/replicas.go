package cluster

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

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
// only after the group itself removed it, but the group's removal is what
// actually ends the replica's role.
func (n *Node) manageReplicas() {
	defer n.background.Done()
	ticker := time.NewTicker(n.config.TickInterval)
	defer ticker.Stop()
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
		for _, descriptor := range m.Shards {
			hosted := n.group(descriptor.ID) != nil
			wanted := slices.Contains(descriptor.Replicas, n.config.ID)
			switch {
			case wanted && !hosted:
				if _, err := n.startGroup(descriptor.ID, descriptor.Bootstrap); err != nil {
					n.config.Logf("cluster: start shard %d: %v", descriptor.ID, err)
				}
			case !wanted && hosted:
				g := n.group(descriptor.ID)
				status := g.node.Status()
				if !slices.Contains(status.Voters, n.config.ID) && !slices.Contains(status.Learners, n.config.ID) {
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
