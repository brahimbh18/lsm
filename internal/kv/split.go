package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"lsm/internal/engine"
	"lsm/internal/raft"
)

// A data group's machine owns a key range [start, end); a nil end means no
// upper bound. It starts as the whole key space and shrinks when the shard
// splits. The range is stored under rangeKey with the data.
var (
	rangeKey     = []byte(ReservedPrefix + "range")
	lastSplitKey = []byte(ReservedPrefix + "last-split")
)

// ErrOutOfRange is returned for keys outside this shard's range.
var ErrOutOfRange = errors.New("kv: key is outside this shard")

// SplitHooks connect a split to the cluster, which owns group lifecycles.
type SplitHooks struct {
	// Prepare seeds the child group (ID child, voters peers) with the
	// parent's keys in [key, end), copied from parent. It runs before the
	// parent's own split batch, and must skip a child that already exists
	// on this node (it then catches up from the child's leader).
	Prepare func(parent *Machine, child uint64, peers []raft.NodeID, key, end []byte) error
	// Committed runs once the parent's split is durable: start the child.
	Committed func(child uint64, peers []raft.NodeID)
}

// SetSplitHooks installs the hooks used when a split op is applied.
func (m *Machine) SetSplitHooks(hooks SplitHooks) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hooks = hooks
}

// Range returns the keys this machine owns: [start, end), nil end = no bound.
func (m *Machine) Range() (start, end []byte) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return bytes.Clone(m.start), bytes.Clone(m.end)
}

// InRange reports whether key belongs to this machine's range.
func (m *Machine) InRange(key []byte) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.inRangeLocked(key)
}

func (m *Machine) inRangeLocked(key []byte) bool {
	return bytes.Compare(key, m.start) >= 0 && (m.end == nil || bytes.Compare(key, m.end) < 0)
}

// LastSplit returns the most recent split of this shard: the child's ID
// and the split key (zero if it never split).
func (m *Machine) LastSplit() (child uint64, key []byte, err error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	value, ok, err := m.db.Get(lastSplitKey)
	if err != nil || !ok || len(value) < 8 {
		return 0, nil, err
	}
	return binary.BigEndian.Uint64(value[:8]), bytes.Clone(value[8:]), nil
}

// Rejected reports whether the command at index was skipped because a key
// was outside the range (a split moved it away after the client was routed
// here). Only recent indexes are remembered.
func (m *Machine) Rejected(index uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, rejected := m.rejected[index]
	return rejected
}

func (m *Machine) rejectLocked(index uint64) {
	if m.rejected == nil {
		m.rejected = make(map[uint64]struct{})
	}
	m.rejected[index] = struct{}{}
	if len(m.rejected) > 4096 {
		for old := range m.rejected {
			if old+4096 < index {
				delete(m.rejected, old)
			}
		}
	}
}

func encodeRange(start, end []byte) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(start)))
	out = append(out, start...)
	if end == nil {
		return append(out, 0)
	}
	return append(append(out, 1), end...)
}

func decodeRange(value []byte) (start, end []byte, err error) {
	if len(value) < 5 {
		return nil, nil, errors.New("kv: short range")
	}
	length := binary.BigEndian.Uint32(value[:4])
	if uint64(len(value)) < 5+uint64(length) {
		return nil, nil, errors.New("kv: short range")
	}
	start = bytes.Clone(value[4 : 4+length])
	if value[4+length] == 1 {
		end = bytes.Clone(value[5+length:])
		if end == nil {
			end = []byte{}
		}
	}
	return start, end, nil
}

// split applies a split op at index: seed the child with [key, end), then,
// in one batch with the applied index, delete those keys here and shrink
// the range; make that durable; then let the child start. Called with no
// lock held, from Apply.
func (m *Machine) split(index uint64, key []byte, split Split) error {
	m.mu.RLock()
	start, end, hooks := m.start, m.end, m.hooks
	inRange := m.inRangeLocked(key) && !bytes.Equal(key, start)
	m.mu.RUnlock()
	if !inRange || hooks.Prepare == nil {
		// Not a valid split point here (or not a data group): skip it the
		// same way on every replica.
		return m.writeApplied(index)
	}
	if err := hooks.Prepare(m, split.Child, split.Peers, key, end); err != nil {
		return fmt.Errorf("kv: prepare split child %d: %w", split.Child, err)
	}
	var batch engine.Batch
	err := m.Scan(key, end, func(k, _ []byte) error {
		batch.Delete(k)
		return nil
	})
	if err != nil {
		return err
	}
	batch.Put(rangeKey, encodeRange(start, key))
	batch.Put(lastSplitKey, append(binary.BigEndian.AppendUint64(nil, split.Child), key...))
	batch.Put(appliedKey, binary.BigEndian.AppendUint64(nil, index))
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.db.Write(&batch); err != nil {
		return err
	}
	// Durable before the child may start: with no per-write fsync, a lost
	// split batch would replay the split and wipe a child that already ran.
	if err := m.db.Flush(); err != nil {
		return err
	}
	m.end = bytes.Clone(key)
	m.applied = index
	m.cond.Broadcast()
	if hooks.Committed != nil {
		m.mu.Unlock()
		hooks.Committed(split.Child, split.Peers)
		m.mu.Lock()
	}
	return nil
}

func (m *Machine) writeApplied(index uint64) error {
	var batch engine.Batch
	batch.Put(appliedKey, binary.BigEndian.AppendUint64(nil, index))
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.db.Write(&batch); err != nil {
		return err
	}
	m.applied = index
	m.cond.Broadcast()
	return nil
}

// SeedFrom fills this (new, empty) machine with source's keys in
// [start, end), sets its range to that and its applied index to applied,
// and makes it durable. It seeds a split child.
func (m *Machine) SeedFrom(source *Machine, start, end []byte, applied uint64) error {
	var batch engine.Batch
	flush := func() error {
		if batch.Len() == 0 {
			return nil
		}
		m.mu.RLock()
		err := m.db.Write(&batch)
		m.mu.RUnlock()
		batch.Reset()
		return err
	}
	err := source.Scan(start, end, func(key, value []byte) error {
		batch.Put(key, value)
		if batch.Len() >= 1024 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	batch.Put(rangeKey, encodeRange(start, end))
	batch.Put(appliedKey, binary.BigEndian.AppendUint64(nil, applied))
	if err := flush(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.db.Flush(); err != nil {
		return err
	}
	m.start, m.end, m.applied = bytes.Clone(start), bytes.Clone(end), applied
	return nil
}

// Stats counts the keys in this machine's range and returns the middle one
// (a good split point); empty if there are fewer than two keys.
func (m *Machine) Stats() (keys int, middle []byte, err error) {
	start, end := m.Range()
	if err := m.Scan(start, end, func([]byte, []byte) error { keys++; return nil }); err != nil {
		return 0, nil, err
	}
	if keys < 2 {
		return keys, nil, nil
	}
	position := 0
	err = m.Scan(start, end, func(key, _ []byte) error {
		position++
		if position == keys/2+1 {
			middle = bytes.Clone(key)
			return errStop
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStop) {
		return 0, nil, err
	}
	return keys, middle, nil
}

var errStop = errors.New("stop")
