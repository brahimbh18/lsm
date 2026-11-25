package engine

import (
	"bytes"

	"lsm/internal/memtable"
)

// Batch collects puts and deletes that DB.Write applies as one atomic unit.
// Keys and values are copied when added, so the caller may reuse its buffers.
// A Batch is not safe for concurrent use.
type Batch struct {
	entries []memtable.Entry
}

// Put adds a write of value under key.
func (b *Batch) Put(key, value []byte) {
	if value == nil {
		value = []byte{} // an empty value is a value, not a delete
	}
	b.entries = append(b.entries, memtable.Entry{Key: bytes.Clone(key), Value: bytes.Clone(value)})
}

// Delete adds a deletion of key.
func (b *Batch) Delete(key []byte) {
	b.entries = append(b.entries, memtable.Entry{Key: bytes.Clone(key), Tombstone: true})
}

// Len returns the number of operations in the batch.
func (b *Batch) Len() int {
	return len(b.entries)
}

// Reset empties the batch so it can be reused.
func (b *Batch) Reset() {
	b.entries = b.entries[:0]
}
