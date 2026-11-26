package engine

import (
	"errors"
	"sync"
	"time"

	"lsm/internal/fsutil"
	"lsm/internal/memtable"
	"lsm/internal/storage"
	"lsm/internal/storage/compaction"
	"lsm/internal/storage/sstable"
	"lsm/internal/wal"
)

var ErrClosed = errors.New("database is closed")

// syncDir and writeManifest are replaced in tests to observe directory syncs
// and inject manifest install failures.
var (
	syncDir       = fsutil.SyncDir
	writeManifest = storage.WriteManifest
)

type memTableState struct {
	id           uint64
	walThroughID uint64
	walPaths     []string
	table        *memtable.MemTable
	wal          *wal.WAL
	walClosed    bool
}

type flushTask struct {
	state *memTableState
}

type sstableStorage interface {
	WriteTable(func(*sstable.Writer) error) (storage.WriteResult, sstable.Summary, error)
}

type compactableStorage interface {
	sstableStorage
	OpenTable(uint64) (*storage.Table, error)
	CreateTable() (*storage.PendingTable, error)
	Delete(uint64) error
}

type FlushStats struct {
	RecordsWritten         int
	BytesWritten           int64
	MemTablesCreated       int
	MemTablesFrozen        int
	MemTablesFlushed       int
	L0SSTablesCreated      int
	SSTableBytes           int64
	TotalSSTableBlocks     int
	FlushDuration          time.Duration
	Compactions            int
	CompactionDuration     time.Duration
	CompactionBytesWritten int64
	WriteGroups            int
	QueueWaits             int
	QueueWaitDuration      time.Duration
}

type DB struct {
	mu         sync.RWMutex
	manifestMu sync.Mutex
	// writeMu guards the write-group queue: pending, leading, and
	// writesClosed. It is never held while doing I/O.
	writeMu      sync.Mutex
	writeCond    *sync.Cond
	pending      []*writeRequest
	leading      bool
	writesClosed bool
	closeMu      sync.Mutex
	// applyMu makes a write group's memtable inserts atomic for readers:
	// the leader holds it exclusively while inserting, Get holds it shared
	// while looking up memtables.
	applyMu          sync.RWMutex
	active           *memTableState
	frozenMemtables  []*flushTask
	flushQueue       chan *flushTask
	flushWorker      sync.WaitGroup
	compactionQueue  chan struct{}
	compactionWorker sync.WaitGroup
	flushStorage     sstableStorage
	flushDone        chan struct{}
	flushErr         error
	writeErr         error
	flushCond        *sync.Cond
	nextMemtableID   uint64
	manifest         storage.Manifest
	tables           *tableCache
	tableRefs        map[uint64]int
	tableRefsCond    *sync.Cond
	tablesDir        string
	compaction       compaction.CompactionPolicy
	// compactionPointers holds, per level, the largest key of the file last
	// compacted from it, so the next compaction picks the following file.
	compactionPointers map[int][]byte
	stats              FlushStats
	options            Options
	walSyncer          walSyncer
	closed             bool
	lastSequence       uint64
	flushPending       int
	newStateHook       func(uint64, *wal.WAL) (*memTableState, error)
	appendEntryHook    func(*wal.WAL, memtable.Entry) error
}

func (db *DB) log(level int, format string, args ...any) {
	if db.options.DebugLogger != nil && db.options.DebugLevel >= level {
		db.options.DebugLogger.Printf(format, args...)
	}
}

func (db *DB) WaitForFlushes() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.flushPending > 0 {
		db.flushCond.Wait()
	}
	return db.flushErr
}

func (db *DB) FlushStats() FlushStats {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.stats
}

func (db *DB) Close() error {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	// Refuse new writes, then wait for queued write groups to drain. The
	// leader may be rotating, which can block on the flush queue; the flush
	// worker keeps draining it, so this wait always ends.
	db.writeMu.Lock()
	db.writesClosed = true
	for db.leading {
		db.writeCond.Wait()
	}
	db.writeMu.Unlock()

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	close(db.flushQueue)
	db.mu.Unlock()
	db.flushWorker.Wait()
	close(db.compactionQueue)
	db.compactionWorker.Wait()
	db.tables.close()
	syncErr := db.walSyncer.Close()
	db.mu.Lock()
	flushErr := db.flushErr
	activeErr := error(nil)
	if db.active != nil && db.active.wal != nil {
		activeErr = db.active.wal.Close()
	}
	for _, task := range db.frozenMemtables {
		if task.state.walClosed {
			continue
		}
		if err := task.state.wal.Close(); activeErr == nil && err != nil {
			activeErr = err
		}
		task.state.walClosed = true
	}
	db.mu.Unlock()
	return errors.Join(flushErr, syncErr, activeErr)
}
