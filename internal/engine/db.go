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
	WriteWithInfo(*sstable.SSTable) (storage.WriteResult, error)
}

type compactableStorage interface {
	sstableStorage
	Read(uint64) (*sstable.SSTable, error)
	OpenTable(uint64) (*storage.Table, error)
	Delete(uint64) error
}

type FlushStats struct {
	RecordsWritten     int
	BytesWritten       int64
	MemTablesCreated   int
	MemTablesFrozen    int
	MemTablesFlushed   int
	L0SSTablesCreated  int
	SSTableBytes       int64
	TotalSSTableBlocks int
	FlushDuration      time.Duration
	Compactions        int
	CompactionDuration time.Duration
	QueueWaits         int
	QueueWaitDuration  time.Duration
}

type DB struct {
	mu               sync.RWMutex
	manifestMu       sync.Mutex
	queueMu          sync.Mutex
	rotationMu       sync.Mutex
	active           *memTableState
	frozenMemtables  []*flushTask
	flushQueue       chan *flushTask
	flushWorker      sync.WaitGroup
	compactionQueue  chan struct{}
	compactionWorker sync.WaitGroup
	flushBuilder     *sstable.Builder
	flushStorage     sstableStorage
	flushDone        chan struct{}
	flushErr         error
	writeErr         error
	flushCond        *sync.Cond
	rotationCond     *sync.Cond
	nextMemtableID   uint64
	manifest         storage.Manifest
	tableRefs        map[uint64]int
	tableRefsCond    *sync.Cond
	tablesDir        string
	compaction       compaction.CompactionPolicy
	stats            FlushStats
	options          Options
	walSyncer        walSyncer
	closed           bool
	lastSequence     uint64
	flushPending     int
	rotating         bool
	newStateHook     func(uint64, *wal.WAL) (*memTableState, error)
	appendEntryHook  func(*wal.WAL, memtable.Entry) error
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
	db.queueMu.Lock()
	defer db.queueMu.Unlock()
	db.rotationMu.Lock()
	defer db.rotationMu.Unlock()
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
