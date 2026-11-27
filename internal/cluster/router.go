package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"time"

	"lsm/internal/kv"
	"lsm/internal/raft"
	"lsm/internal/shard"
)

// router is the server.Store clients talk to. It finds the shard of each
// key in the shard map and hands the operation to this node's replica of
// that shard, which serves it (or redirects to the shard's leader). For a
// shard this node does not host it redirects to a node that does.
type router struct {
	n *Node
}

func (r router) Put(key, value []byte) error {
	g, err := r.route(key)
	if err != nil {
		return err
	}
	return g.store.Put(key, value)
}

func (r router) Get(key []byte) ([]byte, bool, error) {
	g, err := r.route(key)
	if err != nil {
		return nil, false, err
	}
	return g.store.Get(key)
}

func (r router) Delete(key []byte) error {
	g, err := r.route(key)
	if err != nil {
		return err
	}
	return g.store.Delete(key)
}

// route returns this node's replica of the key's shard, or a redirect.
func (r router) route(key []byte) (*group, error) {
	m, err := r.n.shardMap()
	if err != nil {
		return nil, err
	}
	descriptor, ok := m.Find(key)
	if !ok {
		return nil, respError("TRYAGAIN the shard map is not ready yet")
	}
	if g := r.local(descriptor.ID); g != nil {
		return g, nil
	}
	return nil, r.redirect(descriptor)
}

// local returns this node's replica of a shard if it can usefully take a
// request. A replica that is not a voter and knows no leader (a new replica
// still catching up) can neither serve nor redirect to the leader, so the
// request is better sent to another replica. A voter with no leader is
// mid-election: it answers TRYAGAIN until one is chosen.
func (r router) local(id uint64) *group {
	g := r.n.group(id)
	if g == nil {
		return nil
	}
	status := g.node.Status()
	if status.Leader != raft.None || slices.Contains(status.Voters, r.n.config.ID) {
		return g
	}
	return nil
}

// redirect sends the client to another replica of the shard: a random one,
// so that a client retrying after an unreachable node eventually lands on a
// live replica, which then redirects to the shard's leader.
func (r router) redirect(descriptor shard.Descriptor) error {
	candidates := slices.DeleteFunc(slices.Clone(descriptor.Replicas), func(id raft.NodeID) bool { return id == r.n.config.ID })
	rand.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
	for _, id := range candidates {
		if addr, ok := r.n.addrs.clientAddr(id); ok {
			public, _ := r.n.addrs.publicAddr(id)
			return kv.MovedError(addr, public)
		}
	}
	return respError(fmt.Sprintf("TRYAGAIN no known address for a replica of shard %d", descriptor.ID))
}

// Status describes the node: its meta group role, then one line per shard
// it hosts.
func (r router) Status() string {
	meta := r.n.meta.node.Status()
	leaderAddr, _ := r.n.addrs.publicAddr(meta.Leader)
	var out strings.Builder
	fmt.Fprintf(&out, "id:%d\r\nrole:%s\r\nterm:%d\r\nleader:%d\r\nleader_addr:%s\r\n",
		meta.ID, meta.State, meta.Term, meta.Leader, leaderAddr)
	for _, g := range r.n.hostedGroups() {
		status := g.node.Status()
		fmt.Fprintf(&out, "shard_%d:role=%s,term=%d,leader=%d,applied=%d,snapshot=%d\r\n",
			g.id, status.State, status.Term, status.Leader, status.Applied, status.SnapshotIndex)
	}
	return out.String()
}

// Shards lists the shard map (the SHARDS command).
func (r router) Shards() string {
	m, err := r.n.shardMap()
	if err != nil {
		return "error: " + err.Error()
	}
	var out strings.Builder
	for _, descriptor := range m.Shards {
		out.WriteString(descriptor.String() + "\r\n")
	}
	return out.String()
}

// Node membership (CLUSTER ADD/REMOVE/MEMBERS) is membership of the meta
// group: every node is a replica of it.
func (r router) AddNode(id uint64, raftAddr, clientAddr, publicAddr string) error {
	return r.n.meta.store.AddNode(id, raftAddr, clientAddr, publicAddr)
}

func (r router) RemoveNode(id uint64) error {
	return r.n.meta.store.RemoveNode(id)
}

func (r router) Members() string {
	return r.n.meta.store.Members()
}

type respError string

func (e respError) Error() string { return string(e) }
func (e respError) RESP() string  { return string(e) }

// coordinate runs on every node and acts only on the meta group's leader.
// It creates the first shard when the map is empty (the whole key space in
// one group, replicated on up to Config.Replicas meta voters), then keeps
// groups and map in line: replica placement (reconcileReplicas) and splits
// (reconcileSplits).
func (n *Node) coordinate() {
	defer n.background.Done()
	ticker := time.NewTicker(n.config.TickInterval)
	defer ticker.Stop()
	rounds := 0
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		status := n.meta.node.Status()
		if status.State != raft.Leader {
			continue
		}
		m, err := n.shardMap()
		if err != nil {
			continue
		}
		if len(m.Shards) > 0 {
			// Every few ticks: record finished splits, start needed ones.
			rounds++
			if rounds%5 == 0 {
				n.reconcileReplicas(m)
			}
			if n.config.SplitKeys > 0 && rounds%5 == 2 {
				n.reconcileSplits(m)
			}
			continue
		}
		replicas := slices.Clone(status.Voters)
		if len(replicas) > n.config.Replicas {
			replicas = replicas[:n.config.Replicas]
		}
		first := shard.Descriptor{ID: 1, Start: []byte{}, Replicas: replicas, Bootstrap: replicas}
		n.proposeMeta(shard.Update([]shard.Descriptor{first}, nil, 2))
	}
}

// proposeMeta proposes a shard-map change on the meta group.
func (n *Node) proposeMeta(command kv.Command) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return n.meta.node.Propose(ctx, command.Encode())
}
