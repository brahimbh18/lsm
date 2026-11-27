package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"lsm/internal/engine"
	"lsm/internal/kv"
	"lsm/internal/raft"
	"lsm/internal/raftnode"
)

// group is one Raft group hosted by this node: a replica of the meta group
// or of a data shard. Each has its own Raft log and its own LSM engine.
type group struct {
	id      uint64
	dir     string
	node    *raftnode.Node
	machine *kv.Machine
	store   *kv.Store
}

// bootstrapFile records a group's initial voters when the group is created
// on this node, so it can be restarted without the shard map.
const bootstrapFile = "bootstrap.json"

// groupDir is where a data group lives: <data-dir>/groups/<id>.
func (n *Node) groupDir(id uint64) string {
	if id == metaGroup {
		return filepath.Join(n.config.DataDir, "meta")
	}
	return filepath.Join(n.config.DataDir, "groups", fmt.Sprint(id))
}

// openGroup starts this node's replica of group id. bootstrap are the
// group's initial voters (used only when it has no saved state); a node
// not among them starts outside the group and waits to be added.
func (n *Node) openGroup(id uint64, bootstrap []raft.NodeID, onConf func(raft.ConfChange, bool)) (*group, error) {
	dir := n.groupDir(id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if bootstrap != nil {
		data, _ := json.Marshal(bootstrap)
		if err := writeFileSync(filepath.Join(dir, bootstrapFile), data); err != nil {
			return nil, err
		}
	} else {
		data, err := os.ReadFile(filepath.Join(dir, bootstrapFile))
		if err != nil {
			return nil, fmt.Errorf("cluster: group %d has no bootstrap file: %w", id, err)
		}
		if err := json.Unmarshal(data, &bootstrap); err != nil {
			return nil, err
		}
	}
	// The engine needs no per-write fsync: the Raft log is fsynced and the
	// applied index is stored atomically with the data (see kv.Machine).
	machine, err := kv.Open(filepath.Join(dir, "db"), kvOptions())
	if err != nil {
		return nil, err
	}
	if id != metaGroup {
		machine.SetSplitHooks(n.splitHooks())
	}
	node, err := raftnode.Start(raftnode.Config{
		ID: n.config.ID, Peers: bootstrap, Dir: filepath.Join(dir, "raft"),
		TickInterval: n.config.TickInterval, Transport: n.transport.Group(id), StateMachine: machine,
		SnapshotEvery: n.config.SnapshotEvery, OnConfChange: onConf,
	})
	if err != nil {
		machine.Close()
		return nil, err
	}
	store := kv.NewStore(node, machine, n.addrs.clientAddr)
	store.SetPublicAddr(n.addrs.publicAddr)
	return &group{id: id, dir: dir, node: node, machine: machine, store: store}, nil
}

// kvOptions are the engine options of every group's state machine.
func kvOptions() engine.Options {
	return engine.Options{SyncPolicy: engine.SyncPolicyNever}
}

// close stops the group's Raft node and engine.
func (g *group) close() error {
	return errors.Join(g.node.Stop(), g.machine.Close())
}

// writeFileSync writes a small file durably.
func writeFileSync(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}
