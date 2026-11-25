package engine

import (
	"time"

	"lsm/internal/memtable"
)

func (db *DB) setWriteError(err error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setWriteErrorLocked(err)
}

func (db *DB) setWriteErrorLocked(err error) error {
	if db.writeErr == nil {
		db.writeErr = err
	}
	return db.writeErr
}

func (db *DB) checkWritableLocked() error {
	if db.closed {
		return ErrClosed
	}
	if db.writeErr != nil {
		return db.writeErr
	}
	if db.flushErr != nil {
		return db.flushErr
	}
	if err := db.walSyncer.Err(); err != nil {
		return db.setWriteErrorLocked(err)
	}
	if db.lastSequence == ^uint64(0) {
		return ErrSequenceOverflow
	}
	return nil
}

func (db *DB) Put(key, value []byte) error {
	return db.write(key, value, false)
}

func (db *DB) Delete(key []byte) error {
	return db.write(key, nil, true)
}

func (db *DB) write(key, value []byte, tombstone bool) error {
	for {
		db.queueMu.Lock()
		db.mu.Lock()
		if !db.rotating {
			break
		}
		db.mu.Unlock()
		db.queueMu.Unlock()
		db.mu.Lock()
		for db.rotating {
			db.rotationCond.Wait()
		}
		db.mu.Unlock()
	}

	if err := db.checkWritableLocked(); err != nil {
		db.mu.Unlock()
		db.queueMu.Unlock()
		return err
	}
	db.lastSequence++
	sequence := db.lastSequence
	active := db.active
	db.mu.Unlock()

	entry := memtable.Entry{Key: key, Value: value, Seq: sequence, Tombstone: tombstone}
	appendEntry := active.wal.AppendEntry
	if db.appendEntryHook != nil {
		appendEntry = func(entry memtable.Entry) error {
			return db.appendEntryHook(active.wal, entry)
		}
	}
	if err := appendEntry(entry); err != nil {
		db.queueMu.Unlock()
		return db.setWriteError(err)
	}
	if err := db.walSyncer.AfterAppend(active.wal); err != nil {
		db.queueMu.Unlock()
		return db.setWriteError(err)
	}
	if err := active.table.PutEntry(entry); err != nil {
		db.queueMu.Unlock()
		return db.setWriteError(err)
	}
	db.log(2, "[WRITE] key=%s wal=%s", key, active.wal.Path())
	db.mu.Lock()
	db.stats.RecordsWritten++
	db.stats.BytesWritten += int64(len(key) + len(value))
	full := active.table.IsFull()
	nextID := db.nextMemtableID
	if full {
		db.rotationMu.Lock()
		db.rotating = true
	}
	db.mu.Unlock()
	db.queueMu.Unlock()
	if !full {
		return nil
	}

	newActive, err := db.createState(nextID, nil)
	if err == nil {
		err = db.walSyncer.OnRotate(active.wal, newActive.wal)
	}
	if err != nil {
		if newActive != nil && newActive.wal != nil {
			_ = newActive.wal.Close()
		}
		db.mu.Lock()
		db.rotating = false
		db.rotationCond.Broadcast()
		db.mu.Unlock()
		db.rotationMu.Unlock()
		return db.setWriteError(err)
	}

	db.queueMu.Lock()
	db.mu.Lock()
	active.table.Freeze()
	frozen := &flushTask{state: active}
	db.frozenMemtables = append(db.frozenMemtables, frozen)
	db.flushPending++
	db.active = newActive
	db.nextMemtableID++
	db.stats.MemTablesFrozen++
	db.stats.MemTablesCreated++
	db.mu.Unlock()

	db.log(1, "[MEMTABLE] FULL id=%d size=%d threshold=%d", active.id, active.table.Size(), db.options.MemTableMaxSize)
	db.log(1, "[MEMTABLE] FREEZE id=%d wal=%s", active.id, active.wal.Path())
	db.log(1, "[MEMTABLE] CREATE id=%d wal=%s", newActive.id, newActive.wal.Path())
	db.log(1, "[FLUSH QUEUE] ENQUEUE memtable=%d queue_length=%d", frozen.state.id, len(db.flushQueue)+1)
	enqueueStart := time.Now()
	db.flushQueue <- frozen
	enqueueDuration := time.Since(enqueueStart)
	if enqueueDuration > 10*time.Millisecond {
		db.mu.Lock()
		db.stats.QueueWaits++
		db.stats.QueueWaitDuration += enqueueDuration
		db.mu.Unlock()
		db.log(1, "[WRITE] flush queue wait=%s memtable=%d", enqueueDuration, frozen.state.id)
	}
	db.queueMu.Unlock()

	db.mu.Lock()
	db.rotating = false
	db.rotationCond.Broadcast()
	db.mu.Unlock()
	db.rotationMu.Unlock()
	return nil
}
