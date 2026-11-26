// Package memtable holds recent writes in memory, sorted by key, until they
// are flushed to an SSTable.
//
// The table is a skip list: a sorted linked list where each node also has
// links that skip ahead over many nodes. Searching starts on the sparsest
// level and drops a level whenever the next link would overshoot, so finding a
// key, or the place to insert one, takes O(log n) steps instead of the O(n)
// element shifting a sorted slice needs.
//
//	level 2: head ───────────────────► m ───────────────────► nil
//	level 1: head ─────► d ──────────► m ─────► r ──────────► nil
//	level 0: head ─► b ─► d ─► g ─► k ─► m ─► p ─► r ─► t ─► nil
package memtable

import (
	"bytes"
	"errors"
	"iter"
	"math/rand/v2"
	"sync"
)

var ErrImmutable = errors.New("cannot write to immutable memtable")

const (
	// maxHeight bounds the number of levels. With a 1-in-4 promotion rate,
	// 16 levels keep searches logarithmic up to about 4^16 entries.
	maxHeight = 16
	// promotionOdds is the 1-in-N chance that a node also appears one level
	// up, as in LevelDB.
	promotionOdds = 4
)

type Entry struct {
	Key       []byte
	Value     []byte
	Seq       uint64
	Tombstone bool
}

// node is one skip-list element. next[i] is the following node on level i;
// a node of height h appears on levels 0 through h-1.
type node struct {
	entry Entry
	next  []*node
}

type MemTable struct {
	mu      sync.RWMutex
	head    *node
	height  int
	length  int
	size    int
	frozen  bool
	maxSize int
}

func New(maxSize int) *MemTable {
	return &MemTable{
		head:    &node{next: make([]*node, maxHeight)},
		height:  1,
		maxSize: maxSize,
	}
}

func (m *MemTable) Put(key, value []byte) error {
	return m.PutEntry(Entry{Key: key, Value: value})
}

// PutEntry inserts the entry, or replaces the existing entry for its key.
// The key and value are copied.
func (m *MemTable) PutEntry(input Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.frozen {
		return ErrImmutable
	}

	var previous [maxHeight]*node
	found := m.findGreaterOrEqual(input.Key, &previous)
	entry := Entry{
		Key:       bytes.Clone(input.Key),
		Value:     bytes.Clone(input.Value),
		Seq:       input.Seq,
		Tombstone: input.Tombstone,
	}

	if found != nil && bytes.Equal(found.entry.Key, input.Key) {
		m.size -= len(found.entry.Key) + len(found.entry.Value)
		found.entry = entry
		m.size += len(entry.Key) + len(entry.Value)
		return nil
	}

	height := randomHeight()
	if height > m.height {
		for level := m.height; level < height; level++ {
			previous[level] = m.head
		}
		m.height = height
	}
	inserted := &node{entry: entry, next: make([]*node, height)}
	for level := range height {
		inserted.next[level] = previous[level].next[level]
		previous[level].next[level] = inserted
	}
	m.length++
	m.size += len(entry.Key) + len(entry.Value)
	return nil
}

// findGreaterOrEqual returns the first node whose key is >= key, or nil. If
// previous is not nil, it records on each level the last node before that
// position, which is where a new node would be linked in.
func (m *MemTable) findGreaterOrEqual(key []byte, previous *[maxHeight]*node) *node {
	current := m.head
	for level := m.height - 1; level >= 0; level-- {
		for next := current.next[level]; next != nil && bytes.Compare(next.entry.Key, key) < 0; next = current.next[level] {
			current = next
		}
		if previous != nil {
			previous[level] = current
		}
	}
	return current.next[0]
}

// randomHeight returns 1 with probability 3/4, 2 with 3/16, and so on.
func randomHeight() int {
	height := 1
	for height < maxHeight && rand.IntN(promotionOdds) == 0 {
		height++
	}
	return height
}

func (m *MemTable) Get(key []byte) ([]byte, bool) {
	entry, ok := m.Lookup(key)
	if !ok || entry.Tombstone {
		return nil, false
	}
	return entry.Value, true
}

// Lookup returns a copy of the entry stored for key, including tombstones.
func (m *MemTable) Lookup(key []byte) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	found := m.findGreaterOrEqual(key, nil)
	if found == nil || !bytes.Equal(found.entry.Key, key) {
		return Entry{}, false
	}
	entry := found.entry
	entry.Key = bytes.Clone(entry.Key)
	entry.Value = bytes.Clone(entry.Value)
	return entry, true
}

// Entries returns copies of all entries in key order.
func (m *MemTable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]Entry, 0, m.length)
	for current := m.head.next[0]; current != nil; current = current.next[0] {
		entries = append(entries, Entry{
			Key:       bytes.Clone(current.entry.Key),
			Value:     bytes.Clone(current.entry.Value),
			Seq:       current.entry.Seq,
			Tombstone: current.entry.Tombstone,
		})
	}
	return entries
}

// Range returns copies of the entries with start <= key < end, in key
// order. A nil end means no upper bound.
func (m *MemTable) Range(start, end []byte) []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var entries []Entry
	for current := m.findGreaterOrEqual(start, nil); current != nil; current = current.next[0] {
		if end != nil && bytes.Compare(current.entry.Key, end) >= 0 {
			break
		}
		entries = append(entries, Entry{
			Key:       bytes.Clone(current.entry.Key),
			Value:     bytes.Clone(current.entry.Value),
			Seq:       current.entry.Seq,
			Tombstone: current.entry.Tombstone,
		})
	}
	return entries
}

// All yields the entries in key order without copying them. The yielded
// slices share memory with the table, so callers must not modify or retain
// them. It is meant for frozen tables, which never change. The read lock is
// held for the whole loop, so the loop body must not write to the table.
func (m *MemTable) All() iter.Seq[Entry] {
	return func(yield func(Entry) bool) {
		m.mu.RLock()
		defer m.mu.RUnlock()
		for current := m.head.next[0]; current != nil; current = current.next[0] {
			if !yield(current.entry) {
				return
			}
		}
	}
}

// Len returns the number of entries.
func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.length
}

// Size returns the total key and value bytes of the current entries.
func (m *MemTable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.size
}

func (m *MemTable) IsFull() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.size >= m.maxSize
}

func (m *MemTable) Freeze() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.frozen = true
}
