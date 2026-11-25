package engine

import (
	"bytes"
	"fmt"
	"sort"

	"lsm/internal/memtable"
	"lsm/internal/storage"
)

// Get returns the newest value for key. found is false when the key does not
// exist or its newest version is a tombstone.
//
// Layers are searched from newest to oldest, and the search stops at the
// first layer holding the key: the active memtable, frozen memtables (newest
// first), L0 tables (newest first), then L1, L2, and so on. This order matches
// sequence order because flushes and compactions only move data from newer
// layers to older ones, and recovery replays only WAL records newer than every
// SSTable.
//
// A non-nil error means a table that had to be searched failed to open or
// read (for example a checksum mismatch). No value is returned then, because
// the damaged table might hold the newest version.
func (db *DB) Get(key []byte) (value []byte, found bool, err error) {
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
	defer db.releaseTableRefs(tables)

	// Look up memtables under applyMu so a batch is seen whole or not at all.
	db.applyMu.RLock()
	entry, ok := active.Lookup(key)
	for index := len(frozen) - 1; !ok && index >= 0; index-- {
		entry, ok = frozen[index].Lookup(key)
	}
	db.applyMu.RUnlock()
	if ok {
		return visibleValue(entry)
	}
	if _, ok := db.flushStorage.(compactableStorage); !ok {
		return nil, false, nil
	}
	sortNewestFirst(tables)
	for _, meta := range tables {
		if len(meta.Smallest) > 0 && (bytes.Compare(key, meta.Smallest) < 0 || bytes.Compare(key, meta.Largest) > 0) {
			continue
		}
		table, err := db.tables.acquire(meta.ID)
		if err != nil {
			db.log(1, "[GET] OPEN table=%06d error=%v", meta.ID, err)
			return nil, false, fmt.Errorf("open SSTable %06d: %w", meta.ID, err)
		}
		entry, ok, err := table.table.Get(key)
		db.tables.release(table)
		if err != nil {
			db.log(1, "[GET] READ table=%06d error=%v", meta.ID, err)
			return nil, false, fmt.Errorf("read SSTable %06d: %w", meta.ID, err)
		}
		if ok {
			return visibleValue(entry)
		}
	}
	return nil, false, nil
}

// visibleValue turns the newest entry for a key into Get's result: a
// tombstone hides the key.
func visibleValue(entry memtable.Entry) ([]byte, bool, error) {
	if entry.Tombstone {
		return nil, false, nil
	}
	return entry.Value, true, nil
}

// sortNewestFirst orders tables in search order: lower levels first, and
// within L0, higher IDs first. L0 tables may overlap; they are created only by
// flushes, which allocate IDs in flush order, so a higher ID is newer. Tables
// within a level above L0 do not overlap, so their order does not matter.
func sortNewestFirst(tables []storage.TableMeta) {
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].Level != tables[j].Level {
			return tables[i].Level < tables[j].Level
		}
		return tables[i].ID > tables[j].ID
	})
}

func (db *DB) releaseTableRefs(tables []storage.TableMeta) {
	db.mu.Lock()
	for _, table := range tables {
		if db.tableRefs[table.ID] <= 1 {
			delete(db.tableRefs, table.ID)
		} else {
			db.tableRefs[table.ID]--
		}
	}
	db.tableRefsCond.Broadcast()
	db.mu.Unlock()
}

func (db *DB) waitForTableRefs(ids []uint64) {
	db.mu.Lock()
	for {
		inUse := false
		for _, id := range ids {
			if db.tableRefs[id] > 0 {
				inUse = true
				break
			}
		}
		if !inUse {
			break
		}
		db.tableRefsCond.Wait()
	}
	db.mu.Unlock()
}
