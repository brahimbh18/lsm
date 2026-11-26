package engine

import (
	"time"

	"lsm/internal/memtable"
	"lsm/internal/wal"
)

// writeRequest is one atomic write (a Put, a Delete, or a Batch) waiting to
// be committed by a write group.
type writeRequest struct {
	entries []memtable.Entry
	// flush asks the leader to rotate the active memtable after this group
	// even if it is not full, so its contents get flushed.
	flush bool
	err   error
	// wake receives true when this request's goroutine must lead the next
	// group, or false once another leader has committed the request.
	wake chan bool
}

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
	return db.write([]memtable.Entry{{Key: key, Value: value}})
}

func (db *DB) Delete(key []byte) error {
	return db.write([]memtable.Entry{{Key: key, Tombstone: true}})
}

// Write applies every operation in batch atomically: after a crash either
// all of them are recovered or none, and a reader never observes some
// without the others. Operations take effect in the order they were added,
// so a later operation on the same key wins. An empty batch does nothing.
func (db *DB) Write(batch *Batch) error {
	if batch == nil || len(batch.entries) == 0 {
		return nil
	}
	return db.write(batch.entries)
}

// write commits one entry using leader/follower group commit. Writers queue
// their requests; one writer at a time is the leader. The leader takes every
// queued request (its own included), assigns their sequence numbers, appends
// them to the WAL in one write, syncs once for the whole group, inserts them
// into the memtable in sequence order, and wakes the followers. Leadership
// then passes to the first writer that queued meanwhile. Under
// SyncPolicyAlways this turns one fsync per write into one fsync per group.
//
// Only the leader touches the WAL, memtable, and rotation, so no lock is held
// across the write path, and Close waits for the current leader to finish.
// Flush writes everything written so far to SSTables: it rotates the active
// memtable (if it holds anything) and waits until every queued flush, and any
// compaction they trigger, has finished.
func (db *DB) Flush() error {
	if err := db.submit(&writeRequest{flush: true, wake: make(chan bool, 1)}); err != nil {
		return err
	}
	return db.WaitForFlushes()
}

func (db *DB) write(entries []memtable.Entry) error {
	return db.submit(&writeRequest{entries: entries, wake: make(chan bool, 1)})
}

func (db *DB) submit(request *writeRequest) error {
	db.writeMu.Lock()
	if db.writesClosed {
		db.writeMu.Unlock()
		return ErrClosed
	}
	db.pending = append(db.pending, request)
	lead := !db.leading
	db.leading = true
	db.writeMu.Unlock()

	if !lead {
		if lead = <-request.wake; !lead {
			return request.err
		}
	}

	db.writeMu.Lock()
	group := db.pending
	db.pending = nil
	db.writeMu.Unlock()

	rotateErr := db.commitGroup(group, request)

	db.writeMu.Lock()
	if len(db.pending) > 0 {
		db.pending[0].wake <- true
	} else {
		db.leading = false
		db.writeCond.Broadcast()
	}
	db.writeMu.Unlock()

	if request.err != nil {
		return request.err
	}
	return rotateErr
}

// commitGroup makes a group of writes durable and visible, completes every
// request in it, and rotates the memtable if it is full or a request asked
// for a flush. It returns only a rotation error, which goes to the leader, as
// it previously went to the writer that filled the memtable.
//
// Write requests complete as soon as their entries are visible. Flush
// requests complete only after the rotation (see the deferred function):
// Flush then waits for queued flushes, so waking it before the rotation has
// queued the memtable would let it return while the data is still in memory.
func (db *DB) commitGroup(group []*writeRequest, leader *writeRequest) (rotateErr error) {
	finish := func(err error) {
		for _, request := range group {
			request.err = err
			if request != leader && !request.flush {
				request.wake <- false
			}
		}
	}
	defer func() {
		for _, request := range group {
			if !request.flush {
				continue
			}
			if request.err == nil {
				request.err = rotateErr
			}
			if request != leader {
				request.wake <- false
			}
		}
	}()

	count := 0
	flush := false
	batches := make([][]memtable.Entry, 0, len(group))
	for _, request := range group {
		count += len(request.entries)
		flush = flush || request.flush
		if len(request.entries) > 0 {
			batches = append(batches, request.entries)
		}
	}
	if count == 0 {
		// Only flush requests: nothing to write.
		db.mu.Lock()
		err := db.checkWritableLocked()
		active := db.active
		db.mu.Unlock()
		finish(err)
		if err != nil || active.table.Len() == 0 {
			return nil
		}
		return db.rotate(active)
	}

	db.mu.Lock()
	err := db.checkWritableLocked()
	if err == nil && ^uint64(0)-db.lastSequence < uint64(count) {
		err = ErrSequenceOverflow
	}
	if err != nil {
		db.mu.Unlock()
		finish(err)
		return nil
	}
	// Sequence numbers follow queue order, and within a batch the order in
	// which its operations were added.
	entries := make([]memtable.Entry, 0, count)
	for _, request := range group {
		for index := range request.entries {
			db.lastSequence++
			request.entries[index].Seq = db.lastSequence
			entries = append(entries, request.entries[index])
		}
	}
	active := db.active
	db.mu.Unlock()

	// WAL append (each request is one atomic batch), then one sync for the
	// group, then memtable visibility.
	if err := db.appendToWAL(active.wal, batches); err != nil {
		finish(db.setWriteError(err))
		return nil
	}
	if err := db.walSyncer.AfterAppend(active.wal); err != nil {
		finish(db.setWriteError(err))
		return nil
	}
	// Insert the whole group while holding applyMu, which Get takes for its
	// memtable lookups, so no reader can see part of a batch.
	var bytesWritten int64
	db.applyMu.Lock()
	for _, entry := range entries {
		if err := active.table.PutEntry(entry); err != nil {
			db.applyMu.Unlock()
			finish(db.setWriteError(err))
			return nil
		}
		bytesWritten += int64(len(entry.Key) + len(entry.Value))
		db.log(2, "[WRITE] key=%s seq=%d wal=%s", entry.Key, entry.Seq, active.wal.Path())
	}
	db.applyMu.Unlock()
	db.mu.Lock()
	db.stats.RecordsWritten += len(entries)
	db.stats.BytesWritten += bytesWritten
	db.stats.WriteGroups++
	db.mu.Unlock()
	finish(nil)

	if !active.table.IsFull() && !flush {
		return nil
	}
	return db.rotate(active)
}

func (db *DB) appendToWAL(log *wal.WAL, batches [][]memtable.Entry) error {
	if db.appendEntryHook == nil {
		return log.AppendBatches(batches)
	}
	for _, batch := range batches {
		for _, entry := range batch {
			if err := db.appendEntryHook(log, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

// rotate freezes the full active memtable, installs a new memtable and WAL,
// and queues the frozen one for flushing. Only the write-group leader calls
// it, so no other write can run meanwhile. Queueing blocks while the flush
// queue is full, which applies backpressure to writers.
func (db *DB) rotate(active *memTableState) error {
	db.mu.RLock()
	nextID := db.nextMemtableID
	db.mu.RUnlock()

	newActive, err := db.createState(nextID, nil)
	if err == nil {
		err = db.walSyncer.OnRotate(active.wal, newActive.wal)
	}
	if err != nil {
		if newActive != nil && newActive.wal != nil {
			_ = newActive.wal.Close()
		}
		return db.setWriteError(err)
	}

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
	return nil
}
