package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"lsm/internal/memtable"
	"lsm/internal/storage"
	"lsm/internal/storage/compaction"
	"lsm/internal/storage/sstable"
	"lsm/internal/wal"
)

func Open(options Options) (*DB, error) {
	if options.DataDir == "" {
		options.DataDir = "data"
	}
	walDir := filepath.Join(options.DataDir, "wal")
	tablesDir := filepath.Join(options.DataDir, "tables")
	if options.MemTableMaxSize <= 0 {
		options.MemTableMaxSize = DefaultMemTableMaxSize
	}
	if options.TableCacheSize <= 0 {
		options.TableCacheSize = DefaultTableCacheSize
	}
	if options.TargetFileSize <= 0 {
		options.TargetFileSize = DefaultTargetFileSize
	}
	if options.SyncPolicy < SyncPolicyAlways || options.SyncPolicy > SyncPolicyNever {
		return nil, fmt.Errorf("unknown WAL sync policy %d", options.SyncPolicy)
	}
	if options.SyncPolicy == SyncPolicyEverysec && options.SyncInterval <= 0 {
		if options.SyncInterval == 0 {
			options.SyncInterval = time.Second
		} else {
			return nil, fmt.Errorf("WAL sync interval must be positive for everysec")
		}
	}
	if options.SyncPolicy == SyncPolicyAlways && options.SyncMode == SyncModeAsync {
		options.SyncPolicy = SyncPolicyNever
	}
	if options.CompactionPolicy == (compaction.CompactionPolicy{}) {
		options.CompactionPolicy = compaction.DefaultCompactionPolicy()
	}

	if err := os.MkdirAll(walDir, 0755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	if err := os.MkdirAll(tablesDir, 0755); err != nil {
		return nil, fmt.Errorf("create tables directory: %w", err)
	}
	// MkdirAll may have just created DataDir, wal/, and tables/. Sync the
	// directories holding those entries so they survive power loss.
	for _, directory := range []string{filepath.Dir(options.DataDir), options.DataDir} {
		if err := syncDir(directory); err != nil {
			return nil, fmt.Errorf("sync directory %s: %w", directory, err)
		}
	}
	walIDs, err := walIDs(walDir)
	if err != nil {
		return nil, err
	}
	sstIDs, err := sstableIDs(tablesDir)
	if err != nil {
		return nil, err
	}
	maxWALID := maxID(walIDs)
	if maxWALID == ^uint64(0) {
		return nil, ErrWALIDOverflow
	}
	nextID := maxWALID + 1

	db := &DB{
		flushQueue:         make(chan *flushTask, 1),
		compactionQueue:    make(chan struct{}, 1),
		flushDone:          make(chan struct{}, 1),
		flushStorage:       nil,
		nextMemtableID:     nextID,
		options:            options,
		tablesDir:          tablesDir,
		compaction:         options.CompactionPolicy,
		tableRefs:          make(map[uint64]int),
		compactionPointers: make(map[int][]byte),
	}
	tableStore, err := storage.NewStorage(tablesDir)
	if err != nil {
		return nil, err
	}
	db.flushStorage = tableStore
	db.tables = newTableCache(options.TableCacheSize, func(id uint64) (*storage.Table, error) {
		store, ok := db.flushStorage.(compactableStorage)
		if !ok {
			return nil, errors.New("table storage does not support reads")
		}
		return store.OpenTable(id)
	})
	opened := false
	defer func() {
		if !opened {
			db.tables.close() // release tables cached before a failure
		}
	}()
	manifestExists, err := storage.ManifestExists(tablesDir)
	if err != nil {
		return nil, err
	}
	db.manifest, err = storage.ReadManifest(tablesDir)
	if err != nil {
		return nil, err
	}
	if !manifestExists && len(sstIDs) > 0 {
		// No MANIFEST means a crash during the very first flush, before its
		// manifest install. Adopt every SSTable that decodes. An undecodable
		// file is a partial write whose records are still in a WAL (the WAL
		// boundary was never advanced), so it is skipped and then removed by
		// removeUnlistedTables below.
		for id := range sstIDs {
			table, readErr := tableStore.Read(id)
			if readErr != nil {
				return nil, readErr
			}
			// Verify every block: a crash can persist the footer of a
			// partially written file while earlier pages are missing.
			_, metaErr := sstable.DecodeSSTable(table.Data)
			var meta storage.TableMeta
			if metaErr == nil {
				meta, metaErr = tableMeta(id, 0, table)
			}
			if metaErr != nil {
				db.log(1, "[OPEN] SKIP undecodable unreferenced table=%06d error=%v", id, metaErr)
				continue
			}
			db.manifest.Tables = append(db.manifest.Tables, meta)
			sequence, seqErr := sstable.MaxSequence(table.Data)
			if seqErr != nil {
				return nil, seqErr
			}
			db.manifest.MaxSequence = max(db.manifest.MaxSequence, sequence)
		}
		if err := writeManifest(tablesDir, db.manifest); err != nil {
			return nil, err
		}
	}
	if err := db.removeUnlistedTables(tableStore, sstIDs); err != nil {
		return nil, err
	}
	db.flushCond = sync.NewCond(&db.mu)
	db.writeCond = sync.NewCond(&db.writeMu)
	db.tableRefsCond = sync.NewCond(&db.mu)
	if db.manifest.MinLiveWALID >= nextID {
		if db.manifest.MinLiveWALID == ^uint64(0) {
			return nil, ErrWALIDOverflow
		}
		nextID = db.manifest.MinLiveWALID + 1
	}

	// Restore the sequence counter from the manifest. A manifest written
	// before max_sequence existed has it at zero; derive it once by reading
	// every table. Sequences start at 1, so zero with tables means "absent".
	if db.manifest.MaxSequence == 0 {
		for _, meta := range db.manifest.Tables {
			table, err := tableStore.Read(meta.ID)
			if err != nil {
				return nil, fmt.Errorf("read SSTable %06d listed in manifest: %w", meta.ID, err)
			}
			sequence, err := sstable.MaxSequence(table.Data)
			if err != nil {
				return nil, fmt.Errorf("read SSTable %06d listed in manifest: %w", meta.ID, err)
			}
			db.manifest.MaxSequence = max(db.manifest.MaxSequence, sequence)
		}
	}
	db.lastSequence = db.manifest.MaxSequence
	// Check that every referenced table exists and has a valid footer and
	// index, reading only those (not the data blocks). This also warms the
	// table cache. Block corruption is detected later, when a read hits it.
	for _, meta := range db.manifest.Tables {
		table, err := db.tables.acquire(meta.ID)
		if err != nil {
			return nil, fmt.Errorf("open SSTable %06d listed in manifest: %w", meta.ID, err)
		}
		db.tables.release(table)
	}

	sstableMaxSequence := db.lastSequence

	// Replay WALs at or above the manifest's minimum live ID. SSTable IDs are
	// independent and must not be used to decide whether a WAL was flushed.
	//
	// The recovered memtable respects the size limit: when it reaches it at
	// the end of a WAL, it is frozen and queued for flushing once the flush
	// worker starts, and replay continues into a new memtable. It is cut only
	// between WALs because a flush marks whole WALs as installed (the
	// manifest boundary), so memory stays below about the limit plus one WAL.
	var recoveredFrozen []*flushTask
	recoveredWALPaths := make([]string, 0, len(walIDs))
	activeWALID := uint64(0)
	var activeWAL *wal.WAL
	recoveredTable := memtable.New(options.MemTableMaxSize)
	for _, id := range walIDs {
		path := walPath(walDir, id)
		if id < db.manifest.MinLiveWALID {
			// The manifest boundary says this WAL's records are in installed
			// SSTables; a crash after the install left the file behind.
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return nil, fmt.Errorf("remove flushed WAL %d: %w", id, err)
			}
			db.log(1, "[OPEN] REMOVE flushed wal=%s", path)
			continue
		}
		recovered, err := wal.Open(path)
		if err != nil {
			if activeWAL != nil {
				_ = activeWAL.Close()
			}
			return nil, err
		}
		err = recovered.Replay(func(entry memtable.Entry) error {
			// Flushes run in WAL order and sequences only grow, so an entry at
			// or below the SSTables' highest sequence is already in an
			// SSTable. Skipping it keeps every memtable entry newer than every
			// SSTable entry, which Get relies on. With a manifest WAL boundary
			// this never skips anything; without one (a manifest rebuilt after
			// a crash during the first flush) it drops already-flushed records.
			if entry.Seq <= sstableMaxSequence {
				return nil
			}
			if entry.Seq > db.lastSequence {
				db.lastSequence = entry.Seq
			}
			return recoveredTable.PutEntry(entry)
		})
		if err != nil {
			_ = recovered.Close()
			if activeWAL != nil {
				_ = activeWAL.Close()
			}
			return nil, err
		}
		if activeWAL != nil {
			if err := activeWAL.Close(); err != nil {
				_ = recovered.Close()
				return nil, err
			}
		}
		activeWAL, activeWALID = recovered, id
		recoveredWALPaths = append(recoveredWALPaths, path)
		if recoveredTable.IsFull() {
			recoveredTable.Freeze()
			recoveredFrozen = append(recoveredFrozen, &flushTask{state: &memTableState{
				id: activeWALID, walThroughID: activeWALID,
				walPaths: recoveredWALPaths, table: recoveredTable, wal: activeWAL,
			}})
			db.log(1, "[OPEN] FREEZE recovered memtable through wal=%s size=%d", path, recoveredTable.Size())
			recoveredTable = memtable.New(options.MemTableMaxSize)
			recoveredWALPaths = nil
			activeWAL = nil // now owned by the frozen memtable; its flush closes it
		}
	}
	if activeWAL != nil {
		db.active = &memTableState{
			id: activeWALID, walThroughID: activeWALID,
			walPaths: recoveredWALPaths, table: recoveredTable, wal: activeWAL,
		}
		db.nextMemtableID = nextID
	} else {
		db.active, err = db.newState(nextID, nil)
		if err != nil {
			return nil, err
		}
		db.nextMemtableID = nextID + 1
	}
	db.stats.MemTablesCreated = 1
	db.log(1, "[DB] OPEN")
	db.log(1, "[DB] CONFIG memtable_threshold=%d flush_queue_capacity=%d compaction_l0_bytes=%d compaction_l0_files=%d compaction_level_multiplier=%d",
		options.MemTableMaxSize, cap(db.flushQueue), options.CompactionPolicy.L0TargetBytes,
		options.CompactionPolicy.L0FileTrigger, options.CompactionPolicy.LevelMultiplier)
	db.log(1, "[WAL] CREATE path=%s", db.active.wal.Path())
	db.log(1, "[MEMTABLE] CREATE id=%d wal=%s", db.active.id, db.active.wal.Path())
	db.walSyncer = newWalSyncer(options.SyncPolicy, options.SyncInterval, db.active.wal, db.log)
	db.startFlushWorker()
	db.startCompactionWorker()
	// Queue recovered frozen memtables oldest first, before any write can
	// rotate and queue a newer one: flushing out of order could move the
	// manifest WAL boundary past WALs that are not flushed yet.
	if len(recoveredFrozen) > 0 {
		db.mu.Lock()
		db.frozenMemtables = append(db.frozenMemtables, recoveredFrozen...)
		db.flushPending += len(recoveredFrozen)
		db.stats.MemTablesFrozen += len(recoveredFrozen)
		db.mu.Unlock()
		for _, task := range recoveredFrozen {
			db.flushQueue <- task
		}
	}
	opened = true
	return db, nil
}

func (db *DB) newState(id uint64, existing *wal.WAL) (*memTableState, error) {
	current := existing
	if current == nil {
		var err error
		walDir := filepath.Join(db.options.DataDir, "wal")
		current, err = wal.Open(walPath(walDir, id))
		if err != nil {
			return nil, err
		}
		// Make the new WAL's directory entry durable before writes are
		// acknowledged into it. Under SyncPolicyNever nothing is fsynced.
		if db.options.SyncPolicy != SyncPolicyNever {
			if err := syncDir(walDir); err != nil {
				_ = current.Close()
				return nil, err
			}
		}
	}
	return &memTableState{
		id: id, walThroughID: id, walPaths: []string{current.Path()},
		table: memtable.New(db.options.MemTableMaxSize), wal: current,
	}, nil
}

func (db *DB) createState(id uint64, existing *wal.WAL) (*memTableState, error) {
	if db.newStateHook != nil {
		state, err := db.newStateHook(id, existing)
		if state != nil && state.wal != nil && len(state.walPaths) == 0 {
			state.walThroughID = id
			state.walPaths = []string{state.wal.Path()}
		}
		return state, err
	}
	return db.newState(id, existing)
}

// removeUnlistedTables deletes SSTables that the manifest does not reference:
// partial or uninstalled flush and compaction outputs, and compaction inputs
// whose replacement was installed before a crash. It must run only during
// Open, before the workers start, because a running flush legitimately has a
// written but not yet listed table.
func (db *DB) removeUnlistedTables(tableStore *storage.Storage, ids map[uint64]bool) error {
	listed := make(map[uint64]bool, len(db.manifest.Tables))
	for _, meta := range db.manifest.Tables {
		listed[meta.ID] = true
	}
	for id := range ids {
		if listed[id] {
			continue
		}
		if err := tableStore.Delete(id); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove unreferenced SSTable %06d: %w", id, err)
		}
		db.log(1, "[OPEN] REMOVE unreferenced table=%06d", id)
	}
	return nil
}

func walPath(directory string, id uint64) string {
	return filepath.Join(directory, fmt.Sprintf("wal-%06d.log", id))
}

func walIDs(directory string) ([]uint64, error) {
	return numberedFiles(directory, "wal-", ".log")
}

func sstableIDs(directory string) (map[uint64]bool, error) {
	ids, err := numberedFiles(directory, "", ".sst")
	result := make(map[uint64]bool, len(ids))
	for _, id := range ids {
		result[id] = true
	}
	return result, err
}

func numberedFiles(directory, prefix, suffix string) ([]uint64, error) {
	entries, err := os.ReadDir(directory)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || filepath.Ext(name) != suffix || len(name) <= len(prefix)+len(suffix) || name[:len(prefix)] != prefix {
			continue
		}
		id, err := strconv.ParseUint(name[len(prefix):len(name)-len(suffix)], 10, 64)
		if err == nil {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func maxID(groups ...[]uint64) uint64 {
	var max uint64
	for _, group := range groups {
		for _, id := range group {
			if id > max {
				max = id
			}
		}
	}
	return max
}
