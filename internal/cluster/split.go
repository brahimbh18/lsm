package cluster

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"lsm/internal/client"
	"lsm/internal/kv"
	"lsm/internal/raft"
	"lsm/internal/raftnode"
	"lsm/internal/shard"
)

// splitHooks connect a data group's split to group lifecycles here.
func (n *Node) splitHooks() kv.SplitHooks {
	return kv.SplitHooks{
		// Seed the child with the parent's upper half as a snapshot at index
		// 1. Every replica applying the split seeds an identical child; a
		// replica added later receives that snapshot from the child's
		// leader. A child already on this node (started earlier, or created
		// empty by the replica manager while this node lagged) is left
		// alone: it catches up from its leader.
		Prepare: func(parent *kv.Machine, child uint64, peers []raft.NodeID, key, end []byte) error {
			dir := n.groupDir(child)
			if !n.beginSeeding(child) {
				return nil
			}
			if _, err := os.Stat(filepath.Join(dir, bootstrapFile)); err == nil {
				return nil // seeded and committed before a crash
			}
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
			machine, err := kv.Open(filepath.Join(dir, "db"), kvOptions())
			if err != nil {
				return err
			}
			err = machine.SeedFrom(parent, key, end, 1)
			var data []byte
			if err == nil {
				data, _, err = machine.Snapshot()
			}
			if closeErr := machine.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				return err
			}
			return raftnode.Seed(filepath.Join(dir, "raft"), raft.Snapshot{Index: 1, Term: 1, Voters: peers, Data: data})
		},
		// The parent's split is durable: the child may run.
		Committed: func(child uint64, peers []raft.NodeID) {
			n.endSeeding(child)
			if _, err := n.startGroup(child, peers); err != nil {
				n.config.Logf("cluster: start split child %d: %v", child, err)
			}
		},
	}
}

// beginSeeding marks a split child as being seeded, so nothing starts it
// meanwhile, and reports whether it should be seeded (false if it already
// runs here).
func (n *Node) beginSeeding(child uint64) bool {
	n.groupsMu.Lock()
	defer n.groupsMu.Unlock()
	if _, running := n.groups[child]; running {
		return false
	}
	n.seeding[child] = true
	return true
}

func (n *Node) endSeeding(child uint64) {
	n.groupsMu.Lock()
	defer n.groupsMu.Unlock()
	delete(n.seeding, child)
}

// ShardCommand runs a SHARD admin command on this node's replica of the
// shard (the replica redirects to the shard's leader), or redirects to a
// replica if this node has none:
//
//	SHARD INFO <id>                          range, key count, middle key, members
//	SHARD MEMBERS <id>                       the group's members (cheap)
//	SHARD ADD <id> <node>                    add a replica (learner, then promoted)
//	SHARD REMOVE <id> <node>                 remove a replica
//	SHARD SPLIT <id> <hex key> <child> <peers comma-separated>
func (r router) ShardCommand(args [][]byte) (string, error) {
	if len(args) < 2 {
		return "", respError("ERR usage: SHARD INFO <id> | SHARD SPLIT <id> <hex key> <child> <peers>")
	}
	id, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		return "", respError("ERR shard ID must be a number")
	}
	g := r.local(id)
	if g == nil {
		m, err := r.n.shardMap()
		if err != nil {
			return "", err
		}
		descriptor, ok := m.Get(id)
		if !ok {
			return "", respError(fmt.Sprintf("ERR no shard %d", id))
		}
		return "", r.redirect(descriptor)
	}
	switch strings.ToUpper(string(args[0])) {
	case "INFO":
		return g.store.Info()
	case "MEMBERS":
		return g.store.ShardMembers()
	case "ADD", "REMOVE":
		if len(args) != 3 {
			return "", respError("ERR usage: SHARD ADD|REMOVE <id> <node>")
		}
		node, err := strconv.ParseUint(string(args[2]), 10, 64)
		if err != nil || node == 0 {
			return "", respError("ERR node ID must be a positive number")
		}
		if strings.EqualFold(string(args[0]), "ADD") {
			err = g.store.AddReplica(raft.NodeID(node))
		} else {
			err = g.store.RemoveReplica(raft.NodeID(node))
		}
		if err != nil {
			return "", err
		}
		return "OK", nil
	case "SPLIT":
		if len(args) != 5 {
			return "", respError("ERR usage: SHARD SPLIT <id> <hex key> <child> <peers>")
		}
		key, err := hex.DecodeString(string(args[2]))
		child, err2 := strconv.ParseUint(string(args[3]), 10, 64)
		peers, err3 := parseIDs(string(args[4]))
		if err != nil || err2 != nil || err3 != nil || len(key) == 0 || child == 0 || len(peers) == 0 {
			return "", respError("ERR bad SHARD SPLIT arguments")
		}
		if err := g.store.Split(key, child, peers); err != nil {
			return "", err
		}
		return "OK", nil
	default:
		return "", respError("ERR unknown SHARD subcommand")
	}
}

func parseIDs(text string) ([]raft.NodeID, error) {
	var ids []raft.NodeID
	for _, part := range strings.Split(text, ",") {
		if part == "" {
			continue
		}
		id, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return nil, err
		}
		ids = append(ids, raft.NodeID(id))
	}
	return ids, nil
}

// shardInfo is a parsed SHARD INFO reply.
type shardInfo struct {
	start, end, middle, splitKey []byte
	keys                         int
	voters, learners             []raft.NodeID
	splitChild                   uint64
}

// queryShard asks the shard's leader for SHARD INFO.
func (n *Node) queryShard(descriptor shard.Descriptor) (shardInfo, error) {
	c := n.shardClient(descriptor)
	reply, err := c.Do("SHARD", "INFO", fmt.Sprint(descriptor.ID))
	if err != nil {
		return shardInfo{}, err
	}
	fields := map[string]string{}
	for line := range strings.SplitSeq(reply.Text, "\r\n") {
		if name, value, ok := strings.Cut(line, ":"); ok {
			fields[name] = value
		}
	}
	decode := func(value string) []byte {
		if value == "-" {
			return nil
		}
		b, _ := hex.DecodeString(value)
		if b == nil {
			b = []byte{}
		}
		return b
	}
	info := shardInfo{start: decode(fields["start"]), end: decode(fields["end"]),
		middle: decode(fields["middle"]), splitKey: decode(fields["split_key"])}
	info.keys, _ = strconv.Atoi(fields["keys"])
	info.splitChild, _ = strconv.ParseUint(fields["split_child"], 10, 64)
	info.voters, _ = parseIDs(fields["voters"])
	info.learners, _ = parseIDs(fields["learners"])
	return info, nil
}

// shardClient returns a client that reaches the shard through its replicas.
func (n *Node) shardClient(descriptor shard.Descriptor) *client.Client {
	var seeds []string
	for _, id := range descriptor.Replicas {
		if addr, ok := n.addrs.clientAddr(id); ok {
			seeds = append(seeds, addr)
		}
	}
	if len(seeds) == 0 {
		seeds = []string{n.ClientAddr()}
	}
	c := n.newClient(seeds...)
	c.Timeout = 500 * time.Millisecond
	return c
}

// reconcileSplits records splits the shards report but the map lacks, and
// starts a split for shards over the size limit. Meta leader only.
func (n *Node) reconcileSplits(m shard.Map) {
	for _, descriptor := range m.Shards {
		info, err := n.queryShard(descriptor)
		if err != nil {
			continue
		}
		// The shard split (its range shrank) but the map does not show it.
		if !bytes.Equal(info.end, descriptor.End) && info.splitChild != 0 && bytes.Equal(info.splitKey, info.end) {
			if _, exists := m.Get(info.splitChild); !exists {
				parent := descriptor
				parent.End = info.end
				child := shard.Descriptor{ID: info.splitChild, Start: info.end, End: descriptor.End,
					Replicas: descriptor.Replicas, Bootstrap: []raft.NodeID{}}
				_ = n.proposeMeta(shard.Update([]shard.Descriptor{parent, child}, nil, max(m.NextID, child.ID+1)))
				return // one change per round; the map is re-read next time
			}
			continue
		}
		if n.config.SplitKeys > 0 && info.keys >= n.config.SplitKeys && info.middle != nil && bytes.Equal(info.end, descriptor.End) {
			child := m.NextID
			if err := n.proposeMeta(shard.Update(nil, nil, child+1)); err != nil {
				return
			}
			var peers []string
			for _, id := range info.voters {
				peers = append(peers, fmt.Sprint(id))
			}
			c := n.shardClient(descriptor)
			_, _ = c.Do("SHARD", "SPLIT", fmt.Sprint(descriptor.ID), hex.EncodeToString(info.middle),
				fmt.Sprint(child), strings.Join(peers, ","))
			return
		}
	}
}
