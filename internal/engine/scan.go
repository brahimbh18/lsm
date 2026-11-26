package engine

import (
	"bytes"
	"container/heap"
	"fmt"

	"lsm/internal/memtable"
	"lsm/internal/storage"
)

// Iterator walks live keys in key order over a consistent snapshot taken by
// DB.Scan. It must be closed: until then it pins the SSTables of its
// snapshot, which delays deleting files that compaction has replaced.
// An Iterator is not safe for concurrent use.
type Iterator struct {
	db     *DB
	end    []byte
	queue  sourceQueue
	same   []*scanSource
	pinned []storage.TableMeta
	tables []*cachedTable
	key    []byte
	value  []byte
	err    error
	closed bool
}

// entryIterator is one sorted input of a scan: a memtable range or a table.
type entryIterator interface {
	Next() bool
	Entry() memtable.Entry
	Err() error
}

type scanSource struct {
	entries entryIterator
}

// sliceIterator iterates a sorted slice of entries copied from a memtable.
type sliceIterator struct {
	entries []memtable.Entry
	index   int
}

func (s *sliceIterator) Next() bool {
	if s.index >= len(s.entries) {
		return false
	}
	s.index++
	return true
}
func (s *sliceIterator) Entry() memtable.Entry { return s.entries[s.index-1] }
func (s *sliceIterator) Err() error            { return nil }

// Scan returns an iterator over the live keys k with start <= k < end, in
// key order. A nil start means from the first key; a nil end means through
// the last key. Each key appears once with its newest value; deleted keys
// are skipped.
//
// The iterator sees a consistent snapshot: the memtable entries in range are
// copied when Scan is called (under applyMu, so never part of a batch), and
// the SSTables are pinned and read lazily, one block at a time. Writes,
// flushes, and compactions after Scan returns do not affect it. Memory use is
// the size of the memtable entries in range plus one block per table.
func (db *DB) Scan(start, end []byte) (*Iterator, error) {
	if start == nil {
		start = []byte{}
	}
	db.mu.Lock()
	active := db.active.table
	frozen := make([]*memtable.MemTable, 0, len(db.frozenMemtables))
	for _, task := range db.frozenMemtables {
		frozen = append(frozen, task.state.table)
	}
	tables := append([]storage.TableMeta(nil), db.manifest.Tables...)
	for _, table := range tables {
		db.tableRefs[table.ID]++
	}
	db.mu.Unlock()

	it := &Iterator{db: db, end: bytes.Clone(end), pinned: tables}
	var sources []*scanSource
	db.applyMu.RLock()
	for _, table := range append(frozen, active) {
		if entries := table.Range(start, end); len(entries) > 0 {
			sources = append(sources, &scanSource{entries: &sliceIterator{entries: entries}})
		}
	}
	db.applyMu.RUnlock()

	for _, meta := range tables {
		if len(meta.Smallest) > 0 && (bytes.Compare(meta.Largest, start) < 0 ||
			(end != nil && bytes.Compare(meta.Smallest, end) >= 0)) {
			continue // the table holds no key in range
		}
		table, err := db.tables.acquire(meta.ID)
		if err != nil {
			it.Close()
			return nil, fmt.Errorf("open SSTable %06d: %w", meta.ID, err)
		}
		it.tables = append(it.tables, table)
		sources = append(sources, &scanSource{entries: table.table.IterFrom(start)})
	}
	for _, source := range sources {
		it.advance(source)
	}
	heap.Init(&it.queue)
	if it.err != nil {
		it.Close()
		return nil, it.err
	}
	return it, nil
}

// advance moves source to its next entry and queues it, or drops it at its
// end, recording any read error.
func (it *Iterator) advance(source *scanSource) {
	if source.entries.Next() {
		it.queue = append(it.queue, source)
		return
	}
	if err := source.entries.Err(); err != nil && it.err == nil {
		it.err = err
	}
}

// Next advances to the next live key. It returns false at the end of the
// range or on error; check Err afterwards.
func (it *Iterator) Next() bool {
	if it.closed || it.err != nil {
		return false
	}
	for it.queue.Len() > 0 {
		// The head is the newest version of the smallest remaining key.
		newest := heap.Pop(&it.queue).(*scanSource)
		entry := newest.entries.Entry()
		if it.end != nil && bytes.Compare(entry.Key, it.end) >= 0 {
			it.queue = it.queue[:0]
			return false
		}
		it.key = append(it.key[:0], entry.Key...)
		live := !entry.Tombstone
		if live {
			it.value = append(it.value[:0], entry.Value...)
		}
		// Drop older versions of the same key, then refill the queue.
		it.same = append(it.same[:0], newest)
		for it.queue.Len() > 0 && bytes.Equal(it.queue[0].entries.Entry().Key, it.key) {
			it.same = append(it.same, heap.Pop(&it.queue).(*scanSource))
		}
		for _, source := range it.same {
			if source.entries.Next() {
				heap.Push(&it.queue, source)
			} else if err := source.entries.Err(); err != nil {
				it.err = err
				return false
			}
		}
		if live {
			return true
		}
	}
	return false
}

// Key returns the current key. It is valid until the next call to Next.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value. It is valid until the next call to Next.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the first read error, for example a block checksum mismatch.
func (it *Iterator) Err() error { return it.err }

// Close releases the iterator's tables. It is safe to call more than once.
func (it *Iterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	for _, table := range it.tables {
		it.db.tables.release(table)
	}
	it.db.releaseTableRefs(it.pinned)
	it.queue = nil
	return nil
}

// sourceQueue is a min-heap of scan sources ordered by current key, with the
// highest sequence first among equal keys.
type sourceQueue []*scanSource

func (q sourceQueue) Len() int { return len(q) }
func (q sourceQueue) Less(i, j int) bool {
	left, right := q[i].entries.Entry(), q[j].entries.Entry()
	if comparison := bytes.Compare(left.Key, right.Key); comparison != 0 {
		return comparison < 0
	}
	return left.Seq > right.Seq
}
func (q sourceQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *sourceQueue) Push(x any)   { *q = append(*q, x.(*scanSource)) }
func (q *sourceQueue) Pop() any {
	old := *q
	last := old[len(old)-1]
	*q = old[:len(old)-1]
	return last
}
