// Package shard defines the shard map: which key range belongs to which
// Raft group, and which nodes hold that group's replicas.
//
// The map lives in the meta group (group 0), stored as ordinary keys of a
// kv.Machine:
//
//	shard/<id, 20 digits>  JSON Descriptor
//	next-id                the next unused shard (group) ID, 8 bytes
//
// Shards cover the key space without gaps or overlaps: sorted by Start, each
// shard's End is the next shard's Start, the first starts at "" and the last
// ends at nil (no upper bound).
package shard

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"lsm/internal/kv"
	"lsm/internal/raft"
)

// MetaGroup is the Raft group that holds the shard map and the node list.
const MetaGroup uint64 = 0

// Descriptor describes one shard.
type Descriptor struct {
	ID uint64 `json:"id"`
	// Start and End bound the keys: Start <= key < End; a nil End means no
	// upper bound.
	Start []byte `json:"start"`
	End   []byte `json:"end"`
	// Replicas are the nodes that should hold the shard.
	Replicas []raft.NodeID `json:"replicas"`
	// Bootstrap are the group's initial voters, fixed when it is created:
	// every replica starts its Raft node with them, and nodes added later
	// (not in Bootstrap) start outside the group and wait to be added.
	Bootstrap []raft.NodeID `json:"bootstrap"`
}

// Contains reports whether key falls in the shard's range.
func (d Descriptor) Contains(key []byte) bool {
	return bytes.Compare(key, d.Start) >= 0 && (d.End == nil || bytes.Compare(key, d.End) < 0)
}

// String describes the shard for logs and SHARDS.
func (d Descriptor) String() string {
	end := "∞"
	if d.End != nil {
		end = fmt.Sprintf("%q", d.End)
	}
	return fmt.Sprintf("shard %d [%q, %s) replicas %v", d.ID, d.Start, end, d.Replicas)
}

// Map is the whole shard map, sorted by Start.
type Map struct {
	Shards []Descriptor
	NextID uint64
}

// Find returns the shard that holds key.
func (m Map) Find(key []byte) (Descriptor, bool) {
	// The last shard whose Start <= key.
	index, _ := slices.BinarySearchFunc(m.Shards, key, func(d Descriptor, key []byte) int {
		if bytes.Compare(d.Start, key) <= 0 {
			return -1
		}
		return 1
	})
	if index == 0 {
		return Descriptor{}, false
	}
	shard := m.Shards[index-1]
	return shard, shard.Contains(key)
}

// Get returns the shard with the given ID.
func (m Map) Get(id uint64) (Descriptor, bool) {
	for _, shard := range m.Shards {
		if shard.ID == id {
			return shard, true
		}
	}
	return Descriptor{}, false
}

const (
	shardPrefix = "shard/"
	nextIDKey   = "next-id"
)

func shardKey(id uint64) []byte {
	return fmt.Appendf(nil, "%s%020d", shardPrefix, id)
}

// Read loads the map from the meta group's state machine.
func Read(machine *kv.Machine) (Map, error) {
	var m Map
	err := machine.Scan([]byte(shardPrefix), []byte(strings.TrimSuffix(shardPrefix, "/")+"0"), func(key, value []byte) error {
		var shard Descriptor
		if err := json.Unmarshal(value, &shard); err != nil {
			return fmt.Errorf("shard: decode %s: %w", key, err)
		}
		m.Shards = append(m.Shards, shard)
		return nil
	})
	if err != nil {
		return Map{}, err
	}
	slices.SortFunc(m.Shards, func(a, b Descriptor) int { return bytes.Compare(a.Start, b.Start) })
	value, ok, err := machine.Get([]byte(nextIDKey))
	if err != nil {
		return Map{}, err
	}
	if ok && len(value) == 8 {
		m.NextID = binary.BigEndian.Uint64(value)
	}
	return m, nil
}

// Update returns the meta-group command that writes the given shards (new
// or changed), deletes the shards with the given IDs, and sets NextID if
// nextID is not zero. It is applied atomically.
func Update(put []Descriptor, remove []uint64, nextID uint64) kv.Command {
	var command kv.Command
	for _, shard := range put {
		value, _ := json.Marshal(shard)
		command.Ops = append(command.Ops, kv.Op{Key: shardKey(shard.ID), Value: value})
	}
	for _, id := range remove {
		command.Ops = append(command.Ops, kv.Op{Key: shardKey(id), Delete: true})
	}
	if nextID != 0 {
		command.Ops = append(command.Ops, kv.Op{Key: []byte(nextIDKey), Value: binary.BigEndian.AppendUint64(nil, nextID)})
	}
	return command
}

// Validate checks that the shards cover the key space exactly once.
func (m Map) Validate() error {
	for index, shard := range m.Shards {
		if index == 0 && len(shard.Start) != 0 {
			return fmt.Errorf("shard: first shard starts at %q, not at the beginning", shard.Start)
		}
		if index > 0 {
			previous := m.Shards[index-1]
			if previous.End == nil || !bytes.Equal(previous.End, shard.Start) {
				return fmt.Errorf("shard: gap or overlap between shard %d and shard %d", previous.ID, shard.ID)
			}
		}
		if index == len(m.Shards)-1 && shard.End != nil {
			return fmt.Errorf("shard: last shard ends at %q, not at the end", shard.End)
		}
	}
	return nil
}
