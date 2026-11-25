package engine

import (
	"container/list"
	"sync"

	"lsm/internal/storage"
)

// DefaultTableCacheSize is the number of SSTables kept open by default.
const DefaultTableCacheSize = 256

// tableCache keeps recently used SSTables open with their parsed index, so a
// Get does not reopen the file and reread its index on every lookup. It
// evicts the least recently used table when it holds more than capacity.
//
// Entries are reference counted: a table removed from the cache (by eviction,
// by compaction deleting it, or by close) is closed only once its last user
// releases it, so a concurrent Get never reads a closed file.
type tableCache struct {
	mu       sync.Mutex
	capacity int
	open     func(uint64) (*storage.Table, error)
	tables   map[uint64]*cachedTable
	recency  *list.List // front is most recently used
	closed   bool
}

type cachedTable struct {
	id      uint64
	table   *storage.Table
	refs    int
	element *list.Element // nil once the entry is no longer cached
}

func newTableCache(capacity int, open func(uint64) (*storage.Table, error)) *tableCache {
	return &tableCache{
		capacity: max(capacity, 1),
		open:     open,
		tables:   make(map[uint64]*cachedTable),
		recency:  list.New(),
	}
}

// acquire returns the open table for id, opening and caching it on a miss.
// The caller must call release when done. A miss opens the file while
// holding the cache lock, which keeps the cache simple at the cost of
// serializing concurrent misses.
func (c *tableCache) acquire(id uint64) (*cachedTable, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.tables[id]; ok {
		entry.refs++
		c.recency.MoveToFront(entry.element)
		return entry, nil
	}
	table, err := c.open(id)
	if err != nil {
		return nil, err
	}
	entry := &cachedTable{id: id, table: table, refs: 1}
	if c.closed {
		return entry, nil // not cached; closed by release
	}
	entry.element = c.recency.PushFront(entry)
	c.tables[id] = entry
	for c.recency.Len() > c.capacity {
		c.removeLocked(c.recency.Back().Value.(*cachedTable))
	}
	return entry, nil
}

func (c *tableCache) release(entry *cachedTable) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry.refs--
	if entry.refs == 0 && entry.element == nil {
		_ = entry.table.Close()
	}
}

// evict drops id from the cache, for example before its file is deleted.
func (c *tableCache) evict(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.tables[id]; ok {
		c.removeLocked(entry)
	}
}

// close drops every table; later acquires open tables without caching them.
func (c *tableCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, entry := range c.tables {
		c.removeLocked(entry)
	}
}

func (c *tableCache) removeLocked(entry *cachedTable) {
	delete(c.tables, entry.id)
	c.recency.Remove(entry.element)
	entry.element = nil
	if entry.refs == 0 {
		_ = entry.table.Close()
	}
}
