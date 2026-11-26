package engine

import (
	"bytes"
	"sort"
	"time"

	"lsm/internal/memtable"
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
	if level > 0 {
		db.orderByCompactionPointer(level, source)
	}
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
	// The output is split into files of about TargetFileSize, so each level
	// is made of many files covering slices of the key range, and later
	// compactions can move one file at a time.
	output := &compactionOutput{store: tableStore, target: uint64(db.options.TargetFileSize)}
	iterators := make([]*sstable.Iterator, 0, len(opened))
	for _, table := range opened {
		iterators = append(iterators, table.Iter())
	}
	err := compaction.Merge(output, bottommost, iterators...)
	if err == nil {
		err = output.finishCurrent()
	}
	closeInputs()
	if err != nil {
		output.abort()
		return false, err
	}
	outputMetas := make([]storage.TableMeta, 0, len(output.finished))
	var outputBytes uint64
	for _, table := range output.finished {
		outputMetas = append(outputMetas, storage.TableMeta{
			ID: table.result.ID, Level: level + 1, Size: table.summary.Size,
			Smallest: table.summary.Smallest, Largest: table.summary.Largest,
		})
		outputBytes += table.summary.Size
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
		output.abort()
		return false, nil
	}
	updated := current
	updated.Tables = make([]storage.TableMeta, 0, len(current.Tables)-len(inputs)+len(outputMetas))
	for _, table := range current.Tables {
		if _, remove := inputIDs[table.ID]; !remove {
			updated.Tables = append(updated.Tables, table)
		}
	}
	// If dropping tombstones left nothing, there are no output tables.
	updated.Tables = append(updated.Tables, outputMetas...)
	if err := writeManifest(db.tablesDir, updated); err != nil {
		db.manifestMu.Unlock()
		// Keep the output: if the rename succeeded but the directory sync
		// failed, the on-disk MANIFEST may already reference it. Open removes
		// it later if it turns out to be unreferenced.
		return false, err
	}
	db.mu.Lock()
	db.manifest = updated
	if level > 0 {
		db.compactionPointers[level] = append([]byte(nil), selected[0].Largest...)
	}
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
	var inputBytes uint64
	for _, input := range inputs {
		inputBytes += input.Size
	}
	db.mu.Lock()
	db.stats.Compactions++
	db.stats.CompactionDuration += time.Since(start)
	db.stats.CompactionBytesWritten += int64(outputBytes)
	db.mu.Unlock()
	db.log(1, "[COMPACTION] level=L%d inputs=%d input_bytes=%d outputs=%d output_bytes=%d bottommost=%t duration=%s",
		level, len(inputs), inputBytes, len(outputMetas), outputBytes, bottommost, time.Since(start))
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

// orderByCompactionPointer moves the file to compact next to the front of
// source: the first file (by key) that starts after the largest key of the
// file last compacted from this level, wrapping around to the first file.
// Successive compactions therefore rotate through the level's key range,
// as LevelDB's compaction pointer does. The pointer is kept in memory only.
func (db *DB) orderByCompactionPointer(level int, source []compaction.SSTableMeta) {
	sort.Slice(source, func(i, j int) bool {
		return bytes.Compare(source[i].Smallest, source[j].Smallest) < 0
	})
	db.mu.RLock()
	pointer, ok := db.compactionPointers[level]
	db.mu.RUnlock()
	if !ok {
		return
	}
	for index, table := range source {
		if bytes.Compare(table.Smallest, pointer) > 0 {
			source[0], source[index] = source[index], source[0]
			return
		}
	}
}

// compactionOutput is a compaction.Sink that writes merged entries into
// files of about target bytes, starting a new file when the current one
// reaches the target. Entries arrive in key order, so the files cover
// consecutive, non-overlapping key ranges.
type compactionOutput struct {
	store    compactableStorage
	target   uint64
	current  *storage.PendingTable
	finished []finishedTable
}

type finishedTable struct {
	result  storage.WriteResult
	summary sstable.Summary
}

func (o *compactionOutput) Add(entry memtable.Entry) error {
	if o.current == nil {
		table, err := o.store.CreateTable()
		if err != nil {
			return err
		}
		o.current = table
	}
	if err := o.current.Writer.Add(entry); err != nil {
		return err
	}
	if o.current.Writer.Size() >= o.target {
		return o.finishCurrent()
	}
	return nil
}

// finishCurrent completes the file being written, if any.
func (o *compactionOutput) finishCurrent() error {
	if o.current == nil {
		return nil
	}
	table := o.current
	o.current = nil
	result, summary, err := table.Finish()
	if err != nil {
		return err
	}
	o.finished = append(o.finished, finishedTable{result: result, summary: summary})
	return nil
}

// abort discards every output file written so far.
func (o *compactionOutput) abort() {
	if o.current != nil {
		o.current.Abort()
		o.current = nil
	}
	for _, table := range o.finished {
		_ = o.store.Delete(table.result.ID)
	}
	o.finished = nil
}
