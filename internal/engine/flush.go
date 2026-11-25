package engine

import (
	"bytes"
	"os"
	"time"

	"lsm/internal/storage"
	"lsm/internal/storage/sstable"
)

func (db *DB) startFlushWorker() {
	db.flushWorker.Add(1)
	go func() {
		defer db.flushWorker.Done()
		for task := range db.flushQueue {
			db.log(1, "[FLUSH WORKER] RECEIVED memtable=%d wal=%s", task.state.id, task.state.wal.Path())
			db.mu.RLock()
			err := db.flushErr
			db.mu.RUnlock()
			if err == nil {
				err = db.flush(task)
			}

			db.mu.Lock()
			if err != nil && !task.state.walClosed {
				_ = task.state.wal.Close()
				task.state.walClosed = true
			}
			if err != nil && db.flushErr == nil {
				db.flushErr = err
			}
			if err == nil {
				db.stats.MemTablesFlushed++
				db.stats.L0SSTablesCreated++
			}
			db.flushPending--
			if err == nil {
				db.requestCompactionLocked()
			}
			db.flushCond.Broadcast()
			db.mu.Unlock()
			select {
			case db.flushDone <- struct{}{}:
			default:
			}
		}
	}()
}

func (db *DB) flush(task *flushTask) error {
	start := time.Now()
	db.log(1, "[FLUSH] START memtable=%d wal=%s", task.state.id, task.state.wal.Path())
	blocks := sstable.SplitBlocks(task.state.table.Entries())
	builderStart := time.Now()
	sstable, err := db.flushBuilder.Build(task.state.table)
	if err != nil {
		return err
	}
	builderDuration := time.Since(builderStart)
	db.log(1, "[SSTABLE BUILDER] DONE level=L0 blocks=%d size=%d", len(blocks), len(sstable.Data))
	writeStart := time.Now()
	result, err := db.flushStorage.WriteWithInfo(sstable)
	if err != nil {
		return err
	}
	writeDuration := time.Since(writeStart)
	meta, err := tableMeta(result.ID, 0, sstable)
	if err != nil {
		return err
	}
	db.manifestMu.Lock()
	db.mu.RLock()
	manifest := db.manifest
	manifest.Tables = append(append([]storage.TableMeta(nil), db.manifest.Tables...), meta)
	if task.state.walThroughID >= manifest.MinLiveWALID {
		if task.state.walThroughID == ^uint64(0) {
			db.mu.RUnlock()
			db.manifestMu.Unlock()
			return ErrWALIDOverflow
		}
		manifest.MinLiveWALID = task.state.walThroughID + 1
	}
	db.mu.RUnlock()
	manifestStart := time.Now()
	if err := writeManifest(db.tablesDir, manifest); err != nil {
		db.manifestMu.Unlock()
		return err
	}
	manifestDuration := time.Since(manifestStart)
	db.mu.Lock()
	db.manifest = manifest
	for index, frozen := range db.frozenMemtables {
		if frozen == task {
			db.frozenMemtables = append(db.frozenMemtables[:index], db.frozenMemtables[index+1:]...)
			break
		}
	}
	db.mu.Unlock()
	db.manifestMu.Unlock()
	if err := task.state.wal.Close(); err != nil {
		return err
	}
	db.mu.Lock()
	task.state.walClosed = true
	db.mu.Unlock()
	for _, path := range task.state.walPaths {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	db.mu.Lock()
	db.stats.SSTableBytes += result.Size
	db.stats.TotalSSTableBlocks += len(blocks)
	db.stats.FlushDuration += time.Since(start)
	db.mu.Unlock()
	db.log(1, "[FLUSH] TIMING memtable=%d builder=%s storage=%s write=%s fsync=%s manifest=%s total=%s",
		task.state.id, builderDuration, writeDuration, result.WriteTime, result.SyncTime,
		manifestDuration, time.Since(start))
	db.log(1, "[SSTABLE] WRITE level=L0 file=%s size=%d", result.Path, result.Size)
	db.log(1, "[WAL] CLOSE+DELETE path=%s", task.state.wal.Path())
	db.log(1, "[FLUSH] DONE memtable=%d duration=%s", task.state.id, time.Since(start))
	return nil
}

// tableMeta builds manifest metadata for a table. It reads only the footer,
// index, and last block, so it does not verify every block.
func tableMeta(id uint64, level int, table *sstable.SSTable) (storage.TableMeta, error) {
	reader, err := sstable.NewReader(bytes.NewReader(table.Data), int64(len(table.Data)))
	if err != nil {
		return storage.TableMeta{}, err
	}
	smallest, largest, err := reader.KeyRange()
	if err != nil {
		return storage.TableMeta{}, err
	}
	return storage.TableMeta{
		ID: id, Level: level, Size: uint64(len(table.Data)),
		Smallest: smallest, Largest: largest,
	}, nil
}
