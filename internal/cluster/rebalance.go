package cluster

import (
	"fmt"
	"slices"
	"strings"

	"lsm/internal/raft"
	"lsm/internal/shard"
)

// groupMembers asks a shard's leader for its members.
func (n *Node) groupMembers(descriptor shard.Descriptor) (voters, learners []raft.NodeID, err error) {
	reply, err := n.shardClient(descriptor).Do("SHARD", "MEMBERS", fmt.Sprint(descriptor.ID))
	if err != nil {
		return nil, nil, err
	}
	for line := range strings.SplitSeq(reply.Text, "\r\n") {
		name, value, _ := strings.Cut(line, ":")
		switch name {
		case "voters":
			voters, _ = parseIDs(value)
		case "learners":
			learners, _ = parseIDs(value)
		}
	}
	return voters, learners, nil
}

// reconcileReplicas brings every shard's group in line with the map, one
// membership change per round, and when all agree, improves the map's
// placement (also one change per round). Meta leader only. Each step is
// idempotent and recomputed from current state, so a crash anywhere simply
// resumes in a later round.
//
// Moving a replica from A to B: the map replaces A with B; the group adds B
// (a learner, promoted once caught up); once B votes, the group removes A;
// A notices it is no longer a member and deletes its copy.
func (n *Node) reconcileReplicas(m shard.Map) {
	allAgree := true
	for _, descriptor := range m.Shards {
		voters, learners, err := n.groupMembers(descriptor)
		if err != nil {
			allAgree = false
			continue
		}
		members := append(slices.Clone(voters), learners...)
		for _, want := range descriptor.Replicas {
			if !slices.Contains(members, want) {
				n.shardChange(descriptor, "ADD", want)
				return
			}
		}
		allVote := true
		for _, want := range descriptor.Replicas {
			allVote = allVote && slices.Contains(voters, want)
		}
		for _, have := range members {
			if !slices.Contains(descriptor.Replicas, have) && allVote {
				n.shardChange(descriptor, "REMOVE", have)
				return
			}
		}
		if !allVote || len(members) != len(descriptor.Replicas) {
			allAgree = false
		}
	}
	if allAgree {
		n.improvePlacement(m)
	}
}

func (n *Node) shardChange(descriptor shard.Descriptor, change string, node raft.NodeID) {
	_, err := n.shardClient(descriptor).Do("SHARD", change, fmt.Sprint(descriptor.ID), fmt.Sprint(node))
	if err == nil {
		n.config.Logf("cluster: shard %d: %s node %d", descriptor.ID, strings.ToLower(change), node)
	}
}

// improvePlacement makes one change to the map, in this order: replace
// replicas on nodes that left the cluster, add replicas to shards with too
// few, drop replicas from shards with too many, then move one replica from
// the most to the least loaded node if they differ by two or more.
func (n *Node) improvePlacement(m shard.Map) {
	status := n.meta.node.Status()
	nodes := append(slices.Clone(status.Voters), status.Learners...)
	slices.Sort(nodes)
	if len(nodes) == 0 {
		return
	}
	want := min(n.config.Replicas, len(nodes))
	load := map[raft.NodeID]int{}
	for _, id := range nodes {
		load[id] = 0
	}
	for _, descriptor := range m.Shards {
		for _, id := range descriptor.Replicas {
			if _, member := load[id]; member {
				load[id]++
			}
		}
	}
	// leastLoaded returns the least loaded node not already a replica.
	leastLoaded := func(replicas []raft.NodeID) (raft.NodeID, bool) {
		best, found := raft.None, false
		for _, id := range nodes {
			if !slices.Contains(replicas, id) && (!found || load[id] < load[best]) {
				best, found = id, true
			}
		}
		return best, found
	}
	update := func(descriptor shard.Descriptor, replicas []raft.NodeID, why string) {
		descriptor.Replicas = replicas
		if err := n.proposeMeta(shard.Update([]shard.Descriptor{descriptor}, nil, 0)); err == nil {
			n.config.Logf("cluster: shard %d replicas %v (%s)", descriptor.ID, replicas, why)
		}
	}
	for _, descriptor := range m.Shards {
		for index, id := range descriptor.Replicas {
			if _, member := load[id]; !member {
				replicas := slices.Clone(descriptor.Replicas)
				if next, ok := leastLoaded(replicas); ok {
					replicas[index] = next
				} else {
					replicas = slices.Delete(replicas, index, index+1)
				}
				update(descriptor, replicas, fmt.Sprintf("node %d left", id))
				return
			}
		}
	}
	for _, descriptor := range m.Shards {
		if len(descriptor.Replicas) < want {
			if next, ok := leastLoaded(descriptor.Replicas); ok {
				update(descriptor, append(slices.Clone(descriptor.Replicas), next), "too few replicas")
				return
			}
		}
		if len(descriptor.Replicas) > want {
			busiest := descriptor.Replicas[0]
			for _, id := range descriptor.Replicas {
				if load[id] > load[busiest] {
					busiest = id
				}
			}
			replicas := slices.DeleteFunc(slices.Clone(descriptor.Replicas), func(id raft.NodeID) bool { return id == busiest })
			update(descriptor, replicas, "too many replicas")
			return
		}
	}
	most, least := nodes[0], nodes[0]
	for _, id := range nodes {
		if load[id] > load[most] {
			most = id
		}
		if load[id] < load[least] {
			least = id
		}
	}
	if load[most]-load[least] < 2 {
		return
	}
	for _, descriptor := range m.Shards {
		if slices.Contains(descriptor.Replicas, most) && !slices.Contains(descriptor.Replicas, least) {
			replicas := slices.Clone(descriptor.Replicas)
			replicas[slices.Index(replicas, most)] = least
			update(descriptor, replicas, fmt.Sprintf("balance: node %d has %d, node %d has %d", most, load[most], least, load[least]))
			return
		}
	}
}
