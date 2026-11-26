package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"sync"

	"lsm/internal/engine"
	"lsm/internal/raft"
)

// ReservedPrefix starts every key the state machine keeps for itself. Client
// keys must not start with it (the server rejects them).
const ReservedPrefix = "\x00raft/"

var appliedKey = []byte(ReservedPrefix + "applied")

// ErrReservedKey is returned for client keys that start with ReservedPrefix.
var ErrReservedKey = errors.New("kv: keys starting with \\x00raft/ are reserved")

// Machine applies committed entries to an engine.DB. It implements
// raftnode.StateMachine.
//
// Every Apply writes the commands of all its entries and the new applied
// index in one atomic engine batch. After a crash the engine therefore holds
// either both or neither, and Raft re-applies from the stored applied index.
// This is also why the engine does not need to fsync each batch: whatever it
// loses, it loses together with the applied index, and the Raft log (which
// is fsynced) has the entries to apply again.
type Machine struct {
	db *engine.DB

	mu      sync.RWMutex
	applied uint64
	// watchers are woken whenever applied moves (used by reads, step 10).
	cond *sync.Cond
}

// New wraps db, reading the applied index it holds.
func New(db *engine.DB) (*Machine, error) {
	m := &Machine{db: db}
	m.cond = sync.NewCond(&m.mu)
	value, ok, err := db.Get(appliedKey)
	if err != nil {
		return nil, fmt.Errorf("kv: read applied index: %w", err)
	}
	if ok {
		if len(value) != 8 {
			return nil, fmt.Errorf("kv: applied index has %d bytes, want 8", len(value))
		}
		m.applied = binary.BigEndian.Uint64(value)
	}
	return m, nil
}

// Applied returns the index of the last applied entry.
func (m *Machine) Applied() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.applied
}

// Apply applies committed entries in one atomic batch. No-op entries only
// advance the applied index. A command that does not decode is skipped and
// logged: it was committed, so every node skips it the same way.
func (m *Machine) Apply(entries []raft.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	var batch engine.Batch
	for _, entry := range entries {
		if entry.Type != raft.EntryNormal {
			continue
		}
		command, err := DecodeCommand(entry.Data)
		if err != nil {
			log.Printf("kv: skipping entry %d: %v", entry.Index, err)
			continue
		}
		for _, op := range command.Ops {
			if bytes.HasPrefix(op.Key, []byte(ReservedPrefix)) {
				continue // never let a command overwrite internal state
			}
			if op.Delete {
				batch.Delete(op.Key)
			} else {
				batch.Put(op.Key, op.Value)
			}
		}
	}
	last := entries[len(entries)-1].Index
	batch.Put(appliedKey, binary.BigEndian.AppendUint64(nil, last))
	if err := m.db.Write(&batch); err != nil {
		return err
	}
	m.mu.Lock()
	m.applied = last
	m.cond.Broadcast()
	m.mu.Unlock()
	return nil
}

// Get reads a key from this node's copy. It does not check that the copy is
// up to date; linearizable reads (step 10) wait for the applied index first.
func (m *Machine) Get(key []byte) ([]byte, bool, error) {
	if bytes.HasPrefix(key, []byte(ReservedPrefix)) {
		return nil, false, ErrReservedKey
	}
	return m.db.Get(key)
}

// WaitApplied blocks until the applied index reaches index or done closes,
// and reports whether it was reached.
func (m *Machine) WaitApplied(index uint64, done <-chan struct{}) bool {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-done:
			m.mu.Lock()
			m.cond.Broadcast()
			m.mu.Unlock()
		case <-stop:
		}
	}()
	m.mu.Lock()
	defer m.mu.Unlock()
	for m.applied < index {
		select {
		case <-done:
			return false
		default:
		}
		m.cond.Wait()
	}
	return true
}
