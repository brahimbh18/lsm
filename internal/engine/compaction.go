package engine

import (
	"time"

	"lsm/internal/storage"
	"lsm/internal/storage/compaction"
	"lsm/internal/storage/sstable"
)

func (db *DB) startCompactionWorker() {
	db.compactionWorker.Add(1)
	go func() {
		defer db.compactionWorker.Done()
		for range db.compactionQueue {
			for {
				compacted, err := db.compactOneTriggeredLevel()
				if err != nil {
					db.mu.Lock()
					if db.flushErr == nil {
						db.flushErr = err
					}
					db.mu.Unlock()
					break
				}
				if !compacted {
					break
				}
			}
			db.mu.Lock()
			db.flushPending--
			db.flushCond.Broadcast()
			db.mu.Unlock()
		}
	}()
}

func (db *DB) requestCompaction() {
	db.mu.Lock()
	db.requestCompactionLocked()
	db.mu.Unlock()
}

func (db *DB) requestCompactionLocked() {
	if db.closed {
		return
	}
	select {
	case db.compactionQueue <- struct{}{}:
		db.flushPending++
	default:
	}
}

func (db *DB) compactOneTriggeredLevel() (bool, error) {
	start := time.Now()
	tableStore, ok := db.flushStorage.(compactableStorage)
	if !ok {
		return false, nil
	}

	db.mu.RLock()
	tables := append([]storage.TableMeta(nil), db.manifest.Tables...)
	db.mu.RUnlock()
	level := -1
	maxLevel := 0
	for _, table := range tables {
		if table.Level > maxLevel {
			maxLevel = table.Level
		}
	}
	for candidate := 0; candidate <= maxLevel; candidate++ {
		var bytes uint64
		var count int
		for _, table := range tables {
			if table.Level == candidate {
				bytes += table.Size
				count++
			}
		}
		triggered, err := db.compaction.ShouldCompact(candidate, bytes, count)
		if err != nil {
			return false, err
		}
		if triggered {
			level = candidate
			break
		}
	}
	if level < 0 {
		return false, nil
	}

	source := make([]compaction.SSTableMeta, 0)
	next := make([]compaction.SSTableMeta, 0)
	for _, table := range tables {
		meta := compaction.SSTableMeta{
			ID: table.ID, Level: table.Level, Size: table.Size,
			Smallest: table.Smallest, Largest: table.Largest,
		}
		if table.Level == level {
			source = append(source, meta)
		} else if table.Level == level+1 {
			next = append(next, meta)
		}
	}
	// Tombstones may be dropped only when the output is the bottommost level:
	// then no older version of a deleted key exists anywhere below it.
	bottommost := !hasTablesBelow(tables, level+1)
	selected, overlapping := compaction.SelectCompaction(level, source, next)
	inputs := append(append([]compaction.SSTableMeta(nil), selected...), overlapping...)
	if len(inputs) == 0 {
		return false, nil
	}
	// Stream a k-way merge of the inputs into the output file. Inputs are
	// read one block at a time, so memory does not grow with their size.
	opened := make([]*storage.Table, 0, len(inputs))
	closeInputs := func() {
		for _, table := range opened {
			_ = table.Close()
		}
	}
	for _, input := range inputs {
		table, err := tableStore.OpenTable(input.ID)
		if err != nil {
			closeInputs()
			return false, err
		}
		opened = append(opened, table)
	}
	result, summary, err := tableStore.WriteTable(func(writer *sstable.Writer) error {
		iterators := make([]*sstable.Iterator, 0, len(opened))
		for _, table := range opened {
			iterators = append(iterators, table.Iter())
		}
		return compaction.Merge(writer, bottommost, iterators...)
	})
	closeInputs()
	if err != nil {
		return false, err
	}
	mergedMeta := storage.TableMeta{
		ID: result.ID, Level: level + 1, Size: summary.Size,
		Smallest: summary.Smallest, Largest: summary.Largest,
	}
	inputIDs := make(map[uint64]struct{}, len(inputs))
	for _, input := range inputs {
		inputIDs[input.ID] = struct{}{}
	}

	// Compaction I/O runs without manifestMu. Serialize only the install step,
	// validate the input snapshot, and preserve tables flushed while it ran.
	db.manifestMu.Lock()
	db.mu.RLock()
	current := db.manifest
	db.mu.RUnlock()
	present := make(map[uint64]struct{}, len(inputs))
	for _, table := range current.Tables {
		if _, wanted := inputIDs[table.ID]; wanted {
			present[table.ID] = struct{}{}
		}
	}
	if len(present) != len(inputIDs) || (bottommost && hasTablesBelow(current.Tables, level+1)) {
		db.manifestMu.Unlock()
		if err := tableStore.Delete(result.ID); err != nil {
			return false, err
		}
		return false, nil
	}
	updated := current
	updated.Tables = make([]storage.TableMeta, 0, len(current.Tables)-len(inputs)+1)
	for _, table := range current.Tables {
		if _, remove := inputIDs[table.ID]; !remove {
			updated.Tables = append(updated.Tables, table)
		}
	}
	// If dropping tombstones left nothing, install no output table at all.
	emptyOutput := summary.Entries == 0
	if !emptyOutput {
		updated.Tables = append(updated.Tables, mergedMeta)
	}
	if err := writeManifest(db.tablesDir, updated); err != nil {
		db.manifestMu.Unlock()
		// Keep the output: if the rename succeeded but the directory sync
		// failed, the on-disk MANIFEST may already reference it. Open removes
		// it later if it turns out to be unreferenced.
		return false, err
	}
	db.mu.Lock()
	db.manifest = updated
	db.mu.Unlock()
	db.manifestMu.Unlock()

	inputIDsList := make([]uint64, 0, len(inputIDs))
	for id := range inputIDs {
		inputIDsList = append(inputIDsList, id)
	}
	db.waitForTableRefs(inputIDsList)
	for _, input := range inputs {
		db.tables.evict(input.ID)
		if err := tableStore.Delete(input.ID); err != nil {
			return false, err
		}
	}
	if emptyOutput {
		if err := tableStore.Delete(result.ID); err != nil {
			return false, err
		}
	}
	var inputBytes uint64
	for _, input := range inputs {
		inputBytes += input.Size
	}
	db.mu.Lock()
	db.stats.Compactions++
	db.stats.CompactionDuration += time.Since(start)
	db.mu.Unlock()
	db.log(1, "[COMPACTION] level=L%d inputs=%d input_bytes=%d output_bytes=%d output=%06d.sst bottommost=%t entries=%d duration=%s",
		level, len(inputs), inputBytes, result.Size, result.ID, bottommost, summary.Entries, time.Since(start))
	return true, nil
}

// hasTablesBelow reports whether any table sits at a level deeper than level.
func hasTablesBelow(tables []storage.TableMeta, level int) bool {
	for _, table := range tables {
		if table.Level > level {
			return true
		}
	}
	return false
}
