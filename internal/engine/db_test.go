package engine

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lsm/internal/fsutil"
	"lsm/internal/memtable"
	"lsm/internal/storage"
	"lsm/internal/storage/compaction"
	"lsm/internal/storage/sstable"
	"lsm/internal/wal"
)

// get calls db.Get and reports any read error. It uses t.Errorf, not
// t.Fatalf, so it is safe to call from goroutines.
func get(t *testing.T, db *DB, key []byte) ([]byte, bool) {
	t.Helper()
	value, ok, err := db.Get(key)
	if err != nil {
		t.Errorf("Get(%q) error = %v", key, err)
	}
	return value, ok
}

// noCompactionOptions is testOptions with compaction disabled, for tests
// that need every flushed memtable to stay its own L0 table.
func noCompactionOptions(directory string) Options {
	options := testOptions(directory)
	options.CompactionPolicy = compaction.CompactionPolicy{L0TargetBytes: 1 << 40, L0FileTrigger: 1 << 30, LevelMultiplier: 10}
	return options
}

func testOptions(directory string) Options {
	return Options{
		DataDir:         directory,
		MemTableMaxSize: 10,
	}
}

func TestSyncPolicyParsing(t *testing.T) {
	for value, want := range map[string]SyncPolicy{
		"always": SyncPolicyAlways, "everysec": SyncPolicyEverysec, "never": SyncPolicyNever,
	} {
		got, err := ParseSyncPolicy(value)
		if err != nil || got != want {
			t.Fatalf("ParseSyncPolicy(%q) = %v, %v; want %v, nil", value, got, err, want)
		}
		if got.String() != value {
			t.Fatalf("SyncPolicy.String() = %q, want %q", got.String(), value)
		}
	}
	if _, err := ParseSyncPolicy("invalid"); err == nil {
		t.Fatal("ParseSyncPolicy(invalid) returned nil error")
	}
}

func TestEverysecRejectsNegativeInterval(t *testing.T) {
	_, err := Open(Options{DataDir: t.TempDir(), SyncPolicy: SyncPolicyEverysec, SyncInterval: -time.Second})
	if err == nil {
		t.Fatal("Open() accepted a negative everysec interval")
	}
}

func TestEverysecSyncsBeforeClose(t *testing.T) {
	db, err := Open(Options{
		DataDir: t.TempDir(), SyncPolicy: SyncPolicyEverysec, SyncInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPutFlushesFrozenMemTable(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	oldMemtable := db.active.table

	if err := db.Put([]byte("key"), []byte("value!!!")); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if db.active.table == oldMemtable {
		t.Fatal("full MemTable was not replaced")
	}

	select {
	case <-db.flushDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for flush")
	}

	db.mu.Lock()
	frozenCount := len(db.frozenMemtables)
	db.mu.Unlock()
	if frozenCount != 0 {
		t.Fatalf("immutable MemTables remaining after flush = %d, want 0", frozenCount)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.MinLiveWALID != 2 {
		t.Fatalf("minimum live WAL ID = %d, want 2", manifest.MinLiveWALID)
	}
	if got, ok := get(t, db, []byte("key")); !ok || !bytes.Equal(got, []byte("value!!!")) {
		t.Fatalf("flushed key = %q, found=%v", got, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	files, err := filepath.Glob(filepath.Join(directory, "tables", "*.sst"))
	if err != nil {
		t.Fatalf("Glob() error = %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("SSTable file count = %d, want 1", len(files))
	}
}

func TestCloseDrainsQueuedMemTable(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := db.Put([]byte("key"), []byte("value!!!")); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	if _, err := os.Stat(filepath.Join(directory, "tables", "000001.sst")); err != nil {
		t.Fatalf("queued SSTable was not persisted: %v", err)
	}
	if err := db.Put([]byte("after-close"), []byte("value")); err != ErrClosed {
		t.Fatalf("Put() after Close() error = %v, want %v", err, ErrClosed)
	}
}

func TestOpenCreatesDataDirectory(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	db, err := Open(Options{})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}()

	dataPath := filepath.Join(dir, "data")
	info, err := os.Stat(dataPath)
	if err != nil {
		t.Fatalf("data directory was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("expected %s to be a directory", dataPath)
	}

	walFile := filepath.Join(dataPath, "wal", "wal-000001.log")
	walInfo, err := os.Stat(walFile)
	if err != nil {
		t.Fatalf("WAL file was not created: %v", err)
	}
	if walInfo.IsDir() {
		t.Fatalf("expected %s to be a file, got directory", walFile)
	}
}

func TestOpenPreservesExistingData(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	db, err := Open(Options{})
	if err != nil {
		t.Fatalf("first Open() error = %v", err)
	}

	key := []byte("persistent-key")
	value := []byte("persistent-value")
	if err := db.Put(key, value); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	walFile := filepath.Join(dir, "data", "wal", "wal-000001.log")
	walBefore, err := os.Stat(walFile)
	if err != nil {
		t.Fatalf("wal-000001.log does not exist: %v", err)
	}
	if walBefore.Size() == 0 {
		t.Fatal("wal-000001.log is unexpectedly empty")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}

	// Reopen database from the same directory
	db2, err := Open(Options{})
	if err != nil {
		t.Fatalf("second Open() error = %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Fatalf("second Close() error = %v", err)
		}
	}()

	// Verify wal-000001.log was not destroyed or truncated
	walAfter, err := os.Stat(walFile)
	if err != nil {
		t.Fatalf("wal-000001.log was destroyed or removed: %v", err)
	}
	if walAfter.Size() < walBefore.Size() {
		t.Fatalf("wal-000001.log was truncated: before %d, after %d", walBefore.Size(), walAfter.Size())
	}

	// Verify existing key-value is recovered
	got, ok := get(t, db2, key)
	if !ok {
		t.Fatalf("key %q was not recovered", key)
	}
	if !bytes.Equal(got, value) {
		t.Fatalf("got %q, want %q", got, value)
	}

	// Verify that the active WAL remains wal-000001.log and new writes work
	newKey := []byte("another-key")
	newValue := []byte("another-value")
	if err := db2.Put(newKey, newValue); err != nil {
		t.Fatalf("second Put() error = %v", err)
	}

	gotNew, ok := get(t, db2, newKey)
	if !ok {
		t.Fatalf("new key %q was not recovered", newKey)
	}
	if !bytes.Equal(gotNew, newValue) {
		t.Fatalf("got %q, want %q", gotNew, newValue)
	}
}

func TestConcurrentPutsHaveUniqueSequences(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}

	defer db.Close()

	const writes = 100
	var wait sync.WaitGroup
	for i := 0; i < writes; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			if err := db.Put([]byte{byte(i)}, []byte("value")); err != nil {
				t.Errorf("Put() error = %v", err)
			}
		}(i)
	}
	wait.Wait()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.lastSequence != writes {
		t.Fatalf("last sequence = %d, want %d", db.lastSequence, writes)
	}
	seen := make(map[uint64]bool, writes)
	for _, entry := range db.active.table.Entries() {
		if seen[entry.Seq] {
			t.Fatalf("duplicate sequence %d", entry.Seq)
		}
		seen[entry.Seq] = true
	}
}

func TestRotationFailureLeavesStateUnchanged(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	before := db.active
	wantErr := errors.New("injected state creation failure")
	db.newStateHook = func(uint64, *wal.WAL) (*memTableState, error) {
		return nil, wantErr
	}
	if err := db.Put([]byte("key"), []byte("value-too-large")); !errors.Is(err, wantErr) {
		t.Fatalf("Put() error = %v, want %v", err, wantErr)
	}
	db.mu.RLock()
	if db.active != before {
		db.mu.RUnlock()
		t.Fatal("active state changed after failed rotation")
	}
	if len(db.frozenMemtables) != 0 {
		db.mu.RUnlock()
		t.Fatalf("frozen memtables = %d, want 0", len(db.frozenMemtables))
	}
	if db.flushPending != 0 {
		db.mu.RUnlock()
		t.Fatalf("flush pending = %d, want 0", db.flushPending)
	}
	db.mu.RUnlock()
	if err := db.Put([]byte("later"), []byte("value")); !errors.Is(err, wantErr) {
		t.Fatalf("later Put() error = %v, want sticky %v", err, wantErr)
	}
}

func TestAppendFailureIsSticky(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	wantErr := errors.New("injected append failure")
	db.appendEntryHook = func(*wal.WAL, memtable.Entry) error {
		return wantErr
	}
	if err := db.Put([]byte("key"), []byte("value")); !errors.Is(err, wantErr) {
		t.Fatalf("Put() error = %v, want %v", err, wantErr)
	}
	db.appendEntryHook = nil
	if err := db.Put([]byte("later"), []byte("value")); !errors.Is(err, wantErr) {
		t.Fatalf("later Put() error = %v, want sticky %v", err, wantErr)
	}
}

func TestFlushFailureDoesNotDeadlockWritersOrClose(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	db.flushStorage = failingStorage{}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err == nil {
		t.Fatal("WaitForFlushes() error = nil, want flush failure")
	}
	if err := db.Put([]byte("later"), []byte("value")); err == nil {
		t.Fatal("Put() after flush failure returned nil")
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not return after flush failure")
	}
}

func TestConcurrentRotationsRemainReadable(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const writes = 500
	var wait sync.WaitGroup
	for i := 0; i < writes; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			key := []byte(fmt.Sprintf("key-%03d", i))
			if err := db.Put(key, []byte("value")); err != nil {
				t.Errorf("Put(%q): %v", key, err)
			}
		}(i)
	}
	wait.Wait()
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < writes; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		if value, ok := get(t, db, key); !ok || !bytes.Equal(value, []byte("value")) {
			t.Fatalf("Get(%q) = %q, %v", key, value, ok)
		}
	}
}

func TestRecoveryContinuesSequenceAfterFlush(t *testing.T) {
	dir := t.TempDir()
	options := testOptions(dir)
	options.MemTableMaxSize = 1
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Put([]byte("first"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	options.MemTableMaxSize = 100
	db, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("second"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.lastSequence != 2 {
		t.Fatalf("last sequence after recovery = %d, want 2", db.lastSequence)
	}
	if entries := db.active.table.Entries(); len(entries) != 1 || entries[0].Seq != 2 {
		t.Fatalf("recovered active entries = %+v", entries)
	}
}

func TestGetReadsPersistedSSTablesAfterReopen(t *testing.T) {
	directory := t.TempDir()
	options := testOptions(directory)
	options.MemTableMaxSize = 1
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("persisted"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	got, ok := get(t, db, []byte("persisted"))
	if !ok || !bytes.Equal(got, []byte("value")) {
		t.Fatalf("persisted Get() = %q, found=%v", got, ok)
	}
}

func TestRecoveryUsesManifestWALBoundaryNotSSTableIDs(t *testing.T) {
	directory := t.TempDir()
	walDir := filepath.Join(directory, "wal")
	tablesDir := filepath.Join(directory, "tables")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(tablesDir, 0755); err != nil {
		t.Fatal(err)
	}

	oldTable := memtable.New(0)
	if err := oldTable.PutEntry(memtable.Entry{Key: []byte("table-key"), Value: []byte("table-value"), Seq: 1}); err != nil {
		t.Fatal(err)
	}
	table, err := sstable.NewBuilder().Build(oldTable)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tablesDir, "000002.sst"), table.Data, 0644); err != nil {
		t.Fatal(err)
	}
	meta, err := tableMeta(2, 0, table)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.WriteManifest(tablesDir, storage.Manifest{
		Tables: []storage.TableMeta{meta}, MinLiveWALID: 2,
	}); err != nil {
		t.Fatal(err)
	}

	activeWAL, err := wal.Open(walPath(walDir, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := activeWAL.AppendEntry(memtable.Entry{Key: []byte("wal-key"), Value: []byte("wal-value"), Seq: 2}); err != nil {
		t.Fatal(err)
	}
	if err := activeWAL.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("wal-key")); !ok || !bytes.Equal(value, []byte("wal-value")) {
		t.Fatalf("WAL with colliding SSTable ID: value=%q found=%v", value, ok)
	}
	if value, ok := get(t, db, []byte("table-key")); !ok || !bytes.Equal(value, []byte("table-value")) {
		t.Fatalf("manifest SSTable: value=%q found=%v", value, ok)
	}
}

func TestLegacyWALReplayCannotMaskNewerSSTableVersion(t *testing.T) {
	directory := t.TempDir()
	walDir := filepath.Join(directory, "wal")
	tablesDir := filepath.Join(directory, "tables")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(tablesDir, 0755); err != nil {
		t.Fatal(err)
	}

	newest := memtable.New(0)
	if err := newest.PutEntry(memtable.Entry{Key: []byte("key"), Value: []byte("new"), Seq: 2}); err != nil {
		t.Fatal(err)
	}
	table, err := sstable.NewBuilder().Build(newest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tablesDir, "000001.sst"), table.Data, 0644); err != nil {
		t.Fatal(err)
	}
	meta, err := tableMeta(1, 0, table)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.WriteManifest(tablesDir, storage.Manifest{Tables: []storage.TableMeta{meta}}); err != nil {
		t.Fatal(err)
	}
	legacyWAL, err := wal.Open(walPath(walDir, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := legacyWAL.AppendEntry(memtable.Entry{Key: []byte("key"), Value: []byte("old"), Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := legacyWAL.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("key")); !ok || !bytes.Equal(value, []byte("new")) {
		t.Fatalf("legacy replay Get() = %q, found=%v; want newest SSTable value", value, ok)
	}
}

func TestCompactionDoesNotBlockSnapshotReadsOrDeletePinnedInputs(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(Options{DataDir: directory, MemTableMaxSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("1234567")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}

	base := db.flushStorage.(compactableStorage)
	gate := &compactionReadGate{
		inner: base, compactionStarted: make(chan struct{}), releaseCompaction: make(chan struct{}),
		readerStarted: make(chan struct{}), releaseReader: make(chan struct{}), deleted: make(chan struct{}),
	}
	db.flushStorage = gate
	db.compaction = compaction.CompactionPolicy{L0TargetBytes: 1, L0FileTrigger: 1, LevelMultiplier: 10}

	compactDone := make(chan error, 1)
	go func() {
		_, err := db.compactOneTriggeredLevel()
		compactDone <- err
	}()
	select {
	case <-gate.compactionStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not begin reading its input")
	}

	getDone := make(chan struct {
		value []byte
		ok    bool
	}, 1)
	go func() {
		value, ok := get(t, db, []byte("k"))
		getDone <- struct {
			value []byte
			ok    bool
		}{value, ok}
	}()
	select {
	case <-gate.readerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not read its captured SSTable snapshot")
	}

	close(gate.releaseCompaction)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		manifest, readErr := storage.ReadManifest(filepath.Join(directory, "tables"))
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(manifest.Tables) == 1 && manifest.Tables[0].Level == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Tables) != 1 || manifest.Tables[0].Level != 1 {
		t.Fatalf("compaction did not install output manifest: %+v", manifest.Tables)
	}
	select {
	case <-gate.deleted:
		t.Fatal("compaction deleted an input while a reader still held its snapshot")
	default:
	}
	select {
	case err := <-compactDone:
		t.Fatalf("compaction finished before its reader released the input: %v", err)
	default:
	}

	close(gate.releaseReader)
	select {
	case result := <-getDone:
		if !result.ok || !bytes.Equal(result.value, []byte("1234567")) {
			t.Fatalf("snapshot Get() = %q, found=%v", result.value, result.ok)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not finish after its input read was released")
	}
	select {
	case err := <-compactDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not finish after the reader released its snapshot")
	}
	select {
	case <-gate.deleted:
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not delete its retired input")
	}
}

type compactionReadGate struct {
	inner             compactableStorage
	openCalls         int32
	compactionStarted chan struct{}
	releaseCompaction chan struct{}
	readerStarted     chan struct{}
	releaseReader     chan struct{}
	deleted           chan struct{}
}

func (g *compactionReadGate) WriteTable(fill func(*sstable.Writer) error) (storage.WriteResult, sstable.Summary, error) {
	return g.inner.WriteTable(fill)
}

func (g *compactionReadGate) CreateTable() (*storage.PendingTable, error) {
	return g.inner.CreateTable()
}

// OpenTable is used by compaction to open its input and then by Get. The
// test starts compaction first; the first call pauses compaction and the
// second pauses the reader, each until released.
func (g *compactionReadGate) OpenTable(id uint64) (*storage.Table, error) {
	switch atomic.AddInt32(&g.openCalls, 1) {
	case 1:
		close(g.compactionStarted)
		<-g.releaseCompaction
	case 2:
		close(g.readerStarted)
		<-g.releaseReader
	}
	return g.inner.OpenTable(id)
}

func (g *compactionReadGate) Delete(id uint64) error {
	if err := g.inner.Delete(id); err != nil {
		return err
	}
	select {
	case <-g.deleted:
	default:
		close(g.deleted)
	}
	return nil
}

func TestSequenceOverflow(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.mu.Lock()
	db.lastSequence = ^uint64(0)
	db.mu.Unlock()
	if err := db.Put([]byte("key"), []byte("value")); err != ErrSequenceOverflow {
		t.Fatalf("Put() error = %v, want %v", err, ErrSequenceOverflow)
	}
}

func TestCompactionRunsOneLevelPerFlush(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(Options{
		DataDir:         directory,
		MemTableMaxSize: 1,
		// L1 holds 200 bytes: one single-key table (~127 bytes with its
		// filter) fits; two do not, so one of them moves on to L2.
		CompactionPolicy: compaction.CompactionPolicy{
			L0TargetBytes:   1,
			L0FileTrigger:   100,
			LevelMultiplier: 200,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("first"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Tables) != 1 || manifest.Tables[0].Level != 1 {
		t.Fatalf("after first pass manifest = %+v, want one L1 table", manifest.Tables)
	}

	if err := db.Put([]byte("second"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	manifest, err = storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	levels := make(map[int]int)
	for _, table := range manifest.Tables {
		levels[table.Level]++
	}
	if levels[1] != 1 || levels[2] != 1 {
		t.Fatalf("after worker higher-level pass manifest = %+v, want one L1 and one L2 table", manifest.Tables)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGetPrefersNewestVisibleMemTable(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	db.mu.Lock()
	oldest := db.active
	oldest.table.PutEntry(memtable.Entry{Key: []byte("key"), Value: []byte("oldest"), Seq: 1})
	oldest.table.PutEntry(memtable.Entry{Key: []byte("older-only"), Value: []byte("older"), Seq: 2})
	oldest.table.PutEntry(memtable.Entry{Key: []byte("versioned"), Value: []byte("old-version"), Seq: 2})
	oldest.table.Freeze()
	oldest.walClosed = true
	db.frozenMemtables = append(db.frozenMemtables, &flushTask{state: oldest})
	newest := &memTableState{table: memtable.New(1024), walClosed: true}
	newest.table.PutEntry(memtable.Entry{Key: []byte("key"), Value: []byte("newest"), Seq: 2})
	newest.table.PutEntry(memtable.Entry{Key: []byte("newer-only"), Value: []byte("newer"), Seq: 3})
	newest.table.PutEntry(memtable.Entry{Key: []byte("versioned"), Value: []byte("new-version"), Seq: 3})
	newest.table.Freeze()
	db.frozenMemtables = append(db.frozenMemtables, &flushTask{state: newest})
	db.active = &memTableState{table: memtable.New(1024)}
	db.active.table.PutEntry(memtable.Entry{Key: []byte("key"), Value: []byte("active"), Seq: 4})
	db.mu.Unlock()

	got, ok := get(t, db, []byte("key"))
	if !ok || !bytes.Equal(got, []byte("active")) {
		t.Fatalf("active Get() = %q, found=%v, want active value", got, ok)
	}
	if got, ok := get(t, db, []byte("older-only")); !ok || !bytes.Equal(got, []byte("older")) {
		t.Fatalf("older immutable Get() = %q, found=%v", got, ok)
	}
	if got, ok := get(t, db, []byte("newer-only")); !ok || !bytes.Equal(got, []byte("newer")) {
		t.Fatalf("newer immutable Get() = %q, found=%v", got, ok)
	}
	if got, ok := get(t, db, []byte("versioned")); !ok || !bytes.Equal(got, []byte("new-version")) {
		t.Fatalf("newest immutable Get() = %q, found=%v", got, ok)
	}
	if got, ok := get(t, db, []byte("missing")); ok || got != nil {
		t.Fatalf("missing Get() = %q, found=%v", got, ok)
	}
}

func TestDeleteSemantics(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("key")); err != nil {
		t.Fatal(err)
	}
	if value, ok := get(t, db, []byte("key")); ok || value != nil {
		t.Fatalf("deleted key = %q, found=%v", value, ok)
	}
	if err := db.Delete([]byte("missing")); err != nil {
		t.Fatalf("Delete() missing key error = %v", err)
	}
	if err := db.Put([]byte("key"), []byte{}); err != nil {
		t.Fatal(err)
	}
	if value, ok := get(t, db, []byte("key")); !ok || value == nil || len(value) != 0 {
		t.Fatalf("empty value = %q, found=%v", value, ok)
	}
}

func TestDeleteTombstoneBlocksOlderMemTables(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	db.mu.Lock()
	oldest := db.active
	_ = oldest.table.PutEntry(memtable.Entry{Key: []byte("key"), Value: []byte("old"), Seq: 1})
	oldest.table.Freeze()
	db.frozenMemtables = append(db.frozenMemtables, &flushTask{state: oldest})
	db.active = &memTableState{table: memtable.New(1024)}
	_ = db.active.table.PutEntry(memtable.Entry{Key: []byte("key"), Seq: 2, Tombstone: true})
	db.mu.Unlock()

	if value, ok := get(t, db, []byte("key")); ok || value != nil {
		t.Fatalf("tombstoned key = %q, found=%v", value, ok)
	}
}

func TestDeleteSurvivesFlushAndRecovery(t *testing.T) {
	dir := t.TempDir()
	options := testOptions(dir)
	options.MemTableMaxSize = 1
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("key")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if value, ok := get(t, db, []byte("key")); ok || value != nil {
		t.Fatalf("flushed deleted key = %q, found=%v", value, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("key")); ok || value != nil {
		t.Fatalf("recovered flushed deleted key = %q, found=%v", value, ok)
	}
}

func TestDeleteRecoveryFromWAL(t *testing.T) {
	dir := t.TempDir()
	options := testOptions(dir)
	options.MemTableMaxSize = 1024
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("key")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("key")); ok || value != nil {
		t.Fatalf("WAL-recovered deleted key = %q, found=%v", value, ok)
	}
}

func TestGetConcurrentWithPutsAndFreezes(t *testing.T) {
	options := testOptions(t.TempDir())
	options.MemTableMaxSize = 8
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}

	defer db.Close()

	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		for i := 0; i < 100; i++ {
			if err := db.Put([]byte("key"), []byte("value")); err != nil {
				t.Errorf("Put() error = %v", err)
				return
			}
		}
	}()
	go func() {
		defer wait.Done()
		for i := 0; i < 500; i++ {
			if value, ok := get(t, db, []byte("key")); ok && !bytes.Equal(value, []byte("value")) {
				t.Errorf("Get() = %q, want value", value)
				return
			}
		}
	}()
	wait.Wait()
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if value, ok := get(t, db, []byte("key")); !ok || !bytes.Equal(value, []byte("value")) {
		t.Fatalf("final Get() = %q, found=%v", value, ok)
	}
}

func TestConcurrentPutDelete(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var wait sync.WaitGroup
	for i := 0; i < 100; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			key := []byte("key")
			if i%2 == 0 {
				if err := db.Put(key, []byte("value")); err != nil {
					t.Errorf("Put() error = %v", err)
				}
				return
			}
			if err := db.Delete(key); err != nil {
				t.Errorf("Delete() error = %v", err)
			}
		}(i)
	}
	wait.Wait()
}

func TestRecoveryAfterTornWALTailKeepsLaterWrites(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the middle of appending a WAL record: a header
	// promising a 1-byte key and 5-byte value, followed by only the key.
	walFile, err := os.OpenFile(walPath(filepath.Join(directory, "wal"), 1), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	torn := []byte{0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 2, 'b'}
	if _, err := walFile.Write(torn); err != nil {
		t.Fatal(err)
	}
	if err := walFile.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(testOptions(directory))
	if err != nil {
		t.Fatalf("Open() after torn tail error = %v", err)
	}
	if err := db.Put([]byte("c"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(testOptions(directory))
	if err != nil {
		t.Fatalf("Open() after write following torn tail error = %v", err)
	}
	defer db.Close()
	for key, want := range map[string]string{"a": "1", "c": "3"} {
		if value, ok := get(t, db, []byte(key)); !ok || string(value) != want {
			t.Fatalf("Get(%q) = %q, %v; want %q, true", key, value, ok, want)
		}
	}
	if _, ok := get(t, db, []byte("b")); ok {
		t.Fatal("torn record b became visible")
	}
}

func TestOpenRemovesUnreferencedSSTables(t *testing.T) {
	directory := t.TempDir()
	tablesDir := filepath.Join(directory, "tables")
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 5; index++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%d", index)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	listed, err := storage.ReadManifest(tablesDir)
	if err != nil || len(listed.Tables) == 0 {
		t.Fatalf("manifest = %+v, error = %v", listed, err)
	}

	// A crash while writing a flush or compaction output leaves a partial
	// SSTable that the manifest never references.
	partial := filepath.Join(tablesDir, "999998.sst")
	if err := os.WriteFile(partial, []byte("torn"), 0644); err != nil {
		t.Fatal(err)
	}
	// A crash after a compaction install but before input deletion leaves a
	// complete, decodable, but replaced table. It holds an older version.
	replaced := memtable.New(0)
	if err := replaced.PutEntry(memtable.Entry{Key: []byte("key-0"), Value: []byte("stale"), Seq: 0}); err != nil {
		t.Fatal(err)
	}
	replacedTable, err := sstable.NewBuilder().Build(replaced)
	if err != nil {
		t.Fatal(err)
	}
	complete := filepath.Join(tablesDir, "999999.sst")
	if err := os.WriteFile(complete, replacedTable.Data, 0644); err != nil {
		t.Fatal(err)
	}

	db, err = Open(testOptions(directory))
	if err != nil {
		t.Fatalf("Open() with unreferenced SSTables error = %v", err)
	}
	defer db.Close()
	for index := 0; index < 5; index++ {
		if value, ok := get(t, db, []byte(fmt.Sprintf("key-%d", index))); !ok || string(value) != "value" {
			t.Fatalf("Get(key-%d) = %q, %v", index, value, ok)
		}
	}
	for _, path := range []string{partial, complete} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("unreferenced SSTable %s still exists (stat error %v)", path, err)
		}
	}
	for _, meta := range listed.Tables {
		if _, err := os.Stat(filepath.Join(tablesDir, fmt.Sprintf("%06d.sst", meta.ID))); err != nil {
			t.Fatalf("listed SSTable %06d was removed: %v", meta.ID, err)
		}
	}
}

func TestOpenWithoutManifestSkipsPartialFirstFlush(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Crash during the first flush: the SSTable is partially written and no
	// MANIFEST exists yet. The record is still in the WAL.
	if err := os.WriteFile(filepath.Join(directory, "tables", "000001.sst"), []byte("torn"), 0644); err != nil {
		t.Fatal(err)
	}

	db, err = Open(Options{DataDir: directory})
	if err != nil {
		t.Fatalf("Open() with partial first flush error = %v", err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("key")); !ok || string(value) != "value" {
		t.Fatalf("Get(key) = %q, %v; want value, true", value, ok)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Tables) != 0 {
		t.Fatalf("manifest adopted partial table: %+v", manifest.Tables)
	}
	if _, err := os.Stat(filepath.Join(directory, "tables", "000001.sst")); !os.IsNotExist(err) {
		t.Fatalf("partial first-flush SSTable still exists (stat error %v)", err)
	}
}

func TestOpenFailsWhenManifestTableMissing(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 5; index++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%d", index)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil || len(manifest.Tables) == 0 {
		t.Fatalf("manifest = %+v, error = %v", manifest, err)
	}
	if err := os.Remove(filepath.Join(directory, "tables", fmt.Sprintf("%06d.sst", manifest.Tables[0].ID))); err != nil {
		t.Fatal(err)
	}

	if db, err := Open(testOptions(directory)); err == nil {
		_ = db.Close()
		t.Fatal("Open() succeeded with a manifest-referenced SSTable missing")
	}
}

func TestOpenRemovesWALsBelowManifestBoundary(t *testing.T) {
	directory := t.TempDir()
	walDir := filepath.Join(directory, "wal")
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 5; index++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%d", index)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil || manifest.MinLiveWALID <= 1 {
		t.Fatalf("manifest = %+v, error = %v; want a WAL boundary above 1", manifest, err)
	}

	// A crash after the manifest install but before WAL deletion leaves a
	// flushed WAL behind. Give it a record that must never be replayed.
	stalePath := walPath(walDir, 1)
	stale, err := wal.Open(stalePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := stale.AppendEntry(memtable.Entry{Key: []byte("stale"), Value: []byte("x"), Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := os.Stat(stalePath); !os.IsNotExist(err) {
		t.Fatalf("flushed WAL still exists (stat error %v)", err)
	}
	if _, ok := get(t, db, []byte("stale")); ok {
		t.Fatal("record from a WAL below the manifest boundary was replayed")
	}
	if value, ok := get(t, db, []byte("key-0")); !ok || string(value) != "value" {
		t.Fatalf("Get(key-0) = %q, %v", value, ok)
	}
}

func TestNewWALSyncsWALDirectoryUnlessSyncNever(t *testing.T) {
	for _, test := range []struct {
		policy SyncPolicy
		want   bool
	}{
		{policy: SyncPolicyAlways, want: true},
		{policy: SyncPolicyEverysec, want: true},
		{policy: SyncPolicyNever, want: false},
	} {
		t.Run(test.policy.String(), func(t *testing.T) {
			directory := t.TempDir()
			walDir := filepath.Join(directory, "wal")
			var walDirSyncs atomic.Int32
			syncDir = func(path string) error {
				if path == walDir {
					walDirSyncs.Add(1)
				}
				return fsutil.SyncDir(path)
			}
			t.Cleanup(func() { syncDir = fsutil.SyncDir })

			db, err := Open(Options{DataDir: directory, MemTableMaxSize: 10, SyncPolicy: test.policy})
			if err != nil {
				t.Fatal(err)
			}
			// Open creates WAL 1; this write fills the memtable and rotates to WAL 2.
			if err := db.Put([]byte("key"), []byte("0123456789")); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			got := walDirSyncs.Load()
			if test.want && got < 2 {
				t.Fatalf("wal/ synced %d times, want at least 2 (open and rotation)", got)
			}
			if !test.want && got != 0 {
				t.Fatalf("wal/ synced %d times under never, want 0", got)
			}
		})
	}
}

func TestOpenSyncsCreatedDataDirectories(t *testing.T) {
	parent := t.TempDir()
	directory := filepath.Join(parent, "db")
	synced := map[string]bool{}
	syncDir = func(path string) error {
		synced[path] = true
		return fsutil.SyncDir(path)
	}
	t.Cleanup(func() { syncDir = fsutil.SyncDir })

	db, err := Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{parent, directory} {
		if !synced[path] {
			t.Fatalf("directory %s was not synced; synced = %v", path, synced)
		}
	}
}

func TestCompactionKeepsOutputWhenManifestInstallFails(t *testing.T) {
	directory := t.TempDir()
	tablesDir := filepath.Join(directory, "tables")
	installErr := errors.New("injected manifest install failure")
	writeManifest = func(dir string, manifest storage.Manifest) error {
		for _, table := range manifest.Tables {
			if table.Level > 0 {
				// Model the worst case: the rename reached the disk, then the
				// directory sync failed. The on-disk MANIFEST references the output.
				if err := storage.WriteManifest(dir, manifest); err != nil {
					return err
				}
				return installErr
			}
		}
		return storage.WriteManifest(dir, manifest)
	}
	t.Cleanup(func() { writeManifest = storage.WriteManifest })

	options := Options{
		DataDir:         directory,
		MemTableMaxSize: 1,
		CompactionPolicy: compaction.CompactionPolicy{
			L0TargetBytes:   1,
			L0FileTrigger:   100,
			LevelMultiplier: 100,
		},
	}
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); !errors.Is(err, installErr) {
		t.Fatalf("WaitForFlushes() error = %v, want %v", err, installErr)
	}
	_ = db.Close()

	manifest, err := storage.ReadManifest(tablesDir)
	if err != nil || len(manifest.Tables) != 1 || manifest.Tables[0].Level != 1 {
		t.Fatalf("on-disk manifest = %+v, error = %v; want one L1 table", manifest, err)
	}
	output := filepath.Join(tablesDir, fmt.Sprintf("%06d.sst", manifest.Tables[0].ID))
	if _, err := os.Stat(output); err != nil {
		t.Fatalf("compaction output referenced by the on-disk manifest was deleted: %v", err)
	}

	writeManifest = storage.WriteManifest
	db, err = Open(options)
	if err != nil {
		t.Fatalf("Open() after failed compaction install error = %v", err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("key")); !ok || string(value) != "value" {
		t.Fatalf("Get(key) = %q, %v", value, ok)
	}
}

// Open reads only each table's footer and index, so damage inside a data
// block is reported by the read that hits it, not at startup.
func TestCorruptBlockIsReportedOnReadNotOpen(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(noCompactionOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	// Each write fills the 10-byte memtable, so each key gets its own table.
	// Compaction is off: it could merge several keys into the table corrupted
	// below, and then more than one read would (correctly) fail.
	for index := 0; index < 5; index++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%d", index)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := storage.ReadManifest(filepath.Join(directory, "tables"))
	if err != nil || len(manifest.Tables) == 0 {
		t.Fatalf("manifest = %+v, error = %v", manifest, err)
	}

	// Flip one byte inside the first table's only block; footer and index stay valid.
	path := filepath.Join(directory, "tables", fmt.Sprintf("%06d.sst", manifest.Tables[0].ID))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[20] ^= 0xff
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}

	db, err = Open(noCompactionOptions(directory))
	if err != nil {
		t.Fatalf("Open() with a corrupt data block error = %v", err)
	}
	defer db.Close()
	corrupt := 0
	for index := 0; index < 5; index++ {
		key := []byte(fmt.Sprintf("key-%d", index))
		value, ok, err := db.Get(key)
		switch {
		case errors.Is(err, sstable.ErrChecksumMismatch):
			corrupt++
		case err != nil || !ok || string(value) != "value":
			t.Fatalf("Get(%s) = %q, %v, %v", key, value, ok, err)
		}
	}
	if corrupt != 1 {
		t.Fatalf("%d reads reported the corrupt block, want exactly 1", corrupt)
	}
}

func TestGetReturnsErrorInsteadOfStaleValueWhenTableIsCorrupt(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Each write fills the 10-byte memtable, so each becomes its own SSTable:
	// k=old, k=new, z=other.
	for _, write := range [][2]string{{"k", "old-value!"}, {"k", "new-value!"}, {"z", "other-val!"}} {
		if err := db.Put([]byte(write[0]), []byte(write[1])); err != nil {
			t.Fatal(err)
		}
		if err := db.WaitForFlushes(); err != nil {
			t.Fatal(err)
		}
	}
	if value, ok := get(t, db, []byte("k")); !ok || string(value) != "new-value!" {
		t.Fatalf("Get(k) before corruption = %q, %v", value, ok)
	}

	// Find the table holding k=new-value! and flip a byte inside its value.
	tablesDir := filepath.Join(directory, "tables")
	db.mu.RLock()
	tables := append([]storage.TableMeta(nil), db.manifest.Tables...)
	db.mu.RUnlock()
	corrupted := false
	for _, meta := range tables {
		path := filepath.Join(tablesDir, fmt.Sprintf("%06d.sst", meta.ID))
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if position := bytes.Index(data, []byte("new-value!")); position >= 0 {
			data[position] ^= 0xff
			if err := os.WriteFile(path, data, 0644); err != nil {
				t.Fatal(err)
			}
			corrupted = true
		}
	}
	if !corrupted {
		t.Fatal("no table holds the newest version of k")
	}

	// Before: the damaged newest table was skipped and "old-value!" returned.
	value, ok, err := db.Get([]byte("k"))
	if !errors.Is(err, sstable.ErrChecksumMismatch) || ok || value != nil {
		t.Fatalf("Get(k) = %q, %v, %v; want nil, false, %v", value, ok, err, sstable.ErrChecksumMismatch)
	}
	// Keys outside the damaged table's key range are unaffected.
	if value, ok := get(t, db, []byte("z")); !ok || string(value) != "other-val!" {
		t.Fatalf("Get(z) = %q, %v", value, ok)
	}
}

// corruptTableHolding flips a byte inside the first SSTable that contains
// marker, leaving its footer and index valid.
func corruptTableHolding(t *testing.T, db *DB, marker string) {
	t.Helper()
	db.mu.RLock()
	tables := append([]storage.TableMeta(nil), db.manifest.Tables...)
	db.mu.RUnlock()
	for _, meta := range tables {
		path := filepath.Join(db.tablesDir, fmt.Sprintf("%06d.sst", meta.ID))
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if position := bytes.Index(data, []byte(marker)); position >= 0 {
			data[position] ^= 0xff
			if err := os.WriteFile(path, data, 0644); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatalf("no SSTable holds %q", marker)
}

func TestGetStopsAtNewestLayerHoldingKey(t *testing.T) {
	db, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Two L0 tables, each holding a version of k (each write fills the memtable).
	for _, value := range []string{"version-1!", "version-2!"} {
		if err := db.Put([]byte("k"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		if err := db.WaitForFlushes(); err != nil {
			t.Fatal(err)
		}
	}

	// The older table is never read: the newer L0 table answers first.
	corruptTableHolding(t, db, "version-1!")
	value, ok, err := db.Get([]byte("k"))
	if err != nil || !ok || string(value) != "version-2!" {
		t.Fatalf("Get(k) = %q, %v, %v; want version-2!, true, nil", value, ok, err)
	}

	// A memtable hit never reads SSTables at all.
	corruptTableHolding(t, db, "version-2!")
	if err := db.Put([]byte("k"), []byte("v3")); err != nil {
		t.Fatal(err)
	}
	value, ok, err = db.Get([]byte("k"))
	if err != nil || !ok || string(value) != "v3" {
		t.Fatalf("Get(k) = %q, %v, %v; want v3, true, nil", value, ok, err)
	}
}

func TestSortNewestFirst(t *testing.T) {
	tables := []storage.TableMeta{
		{ID: 3, Level: 1}, {ID: 5, Level: 0}, {ID: 1, Level: 2}, {ID: 9, Level: 0}, {ID: 7, Level: 0},
	}
	sortNewestFirst(tables)
	var got []string
	for _, table := range tables {
		got = append(got, fmt.Sprintf("L%d/%d", table.Level, table.ID))
	}
	if want := "L0/9 L0/7 L0/5 L1/3 L2/1"; fmt.Sprint(got) != "["+want+"]" {
		t.Fatalf("search order = %v, want [%s]", got, want)
	}
}

// slowFirstSyncer delays the first group's sync so other writers queue up
// behind the leader, and counts how many groups were synced.
type slowFirstSyncer struct {
	walSyncer
	syncs atomic.Int32
}

func (s *slowFirstSyncer) AfterAppend(log *wal.WAL) error {
	if s.syncs.Add(1) == 1 {
		time.Sleep(50 * time.Millisecond)
	}
	return s.walSyncer.AfterAppend(log)
}

func TestConcurrentWritesShareOneSyncPerGroup(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), SyncPolicy: SyncPolicyAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	syncer := &slowFirstSyncer{walSyncer: db.walSyncer}
	db.walSyncer = syncer

	const writers = 200
	var wait sync.WaitGroup
	for index := range writers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if err := db.Put(fmt.Appendf(nil, "key-%03d", index), []byte("value")); err != nil {
				t.Errorf("Put(%d) error = %v", index, err)
			}
		}()
	}
	wait.Wait()
	if syncs := syncer.syncs.Load(); syncs >= writers/2 {
		t.Fatalf("%d writes used %d syncs; want them grouped", writers, syncs)
	} else {
		t.Logf("%d writes committed in %d groups", writers, syncs)
	}
	for index := range writers {
		if value, ok := get(t, db, fmt.Appendf(nil, "key-%03d", index)); !ok || string(value) != "value" {
			t.Fatalf("Get(key-%03d) = %q, %v", index, value, ok)
		}
	}
}

func TestConcurrentWritesToOneKeyKeepNewestSequence(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var wait sync.WaitGroup
	for index := range 300 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if err := db.Put([]byte("key"), fmt.Appendf(nil, "%d", index)); err != nil {
				t.Errorf("Put() error = %v", err)
			}
		}()
	}
	wait.Wait()
	entry, ok := db.active.table.Lookup([]byte("key"))
	db.mu.RLock()
	last := db.lastSequence
	db.mu.RUnlock()
	if !ok || entry.Seq != last {
		t.Fatalf("memtable holds seq %d, want the newest sequence %d", entry.Seq, last)
	}
}

// Before write groups, Close took queueMu then rotationMu while a rotating
// writer held rotationMu and waited for queueMu, which could deadlock.
func TestCloseDuringRotationsDoesNotDeadlock(t *testing.T) {
	for attempt := range 20 {
		db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 64})
		if err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		var wait sync.WaitGroup
		for writer := range 8 {
			wait.Add(1)
			go func() {
				defer wait.Done()
				for index := 0; ; index++ {
					select {
					case <-stop:
						return
					default:
					}
					err := db.Put(fmt.Appendf(nil, "w%d-%d", writer, index), []byte("value-value"))
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Errorf("Put() error = %v", err)
						return
					}
				}
			}()
		}
		time.Sleep(time.Duration(attempt%5) * time.Millisecond)
		closed := make(chan error, 1)
		go func() { closed <- db.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Close() error = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("attempt %d: Close() deadlocked with concurrent rotations", attempt)
		}
		close(stop)
		wait.Wait()
		if err := db.Put([]byte("after"), []byte("close")); !errors.Is(err, ErrClosed) {
			t.Fatalf("Put() after Close error = %v, want %v", err, ErrClosed)
		}
	}
}

func TestFailedGroupFailsEveryWriteInIt(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	injected := errors.New("injected append failure")
	release := make(chan struct{})
	var calls atomic.Int32
	db.appendEntryHook = func(*wal.WAL, memtable.Entry) error {
		if calls.Add(1) == 1 {
			<-release // hold the first group so the rest queue into the second
			return nil
		}
		return injected
	}
	first := make(chan error, 1)
	go func() { first <- db.Put([]byte("first"), []byte("value")) }()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	results := make(chan error, 10)
	for index := range 10 {
		go func() { results <- db.Put(fmt.Appendf(nil, "queued-%d", index), []byte("value")) }()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first Put() error = %v", err)
	}
	for range 10 {
		if err := <-results; !errors.Is(err, injected) {
			t.Fatalf("queued Put() error = %v, want %v", err, injected)
		}
	}
	for index := range 10 {
		if _, ok := get(t, db, fmt.Appendf(nil, "queued-%d", index)); ok {
			t.Fatalf("failed write queued-%d became visible", index)
		}
	}
}

func TestCompactionEvictsDeletedTablesFromCache(t *testing.T) {
	db, err := Open(Options{
		DataDir:          t.TempDir(),
		MemTableMaxSize:  10,
		CompactionPolicy: compaction.CompactionPolicy{L0TargetBytes: 1 << 62, L0FileTrigger: 1 << 30, LevelMultiplier: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, key := range []string{"a", "b", "c"} {
		if err := db.Put([]byte(key), []byte("value-"+key+"!!")); err != nil {
			t.Fatal(err)
		}
		if err := db.WaitForFlushes(); err != nil {
			t.Fatal(err)
		}
		// Each value fills the 10-byte memtable, so each key gets its own table.
		get(t, db, []byte(key)) // caches the table holding key
	}
	db.mu.RLock()
	inputs := append([]storage.TableMeta(nil), db.manifest.Tables...)
	db.mu.RUnlock()

	db.compaction = compaction.CompactionPolicy{L0TargetBytes: 1 << 62, L0FileTrigger: 3, LevelMultiplier: 10}
	if compacted, err := db.compactOneTriggeredLevel(); err != nil || !compacted {
		t.Fatalf("compactOneTriggeredLevel() = %v, %v", compacted, err)
	}
	db.tables.mu.Lock()
	for _, input := range inputs {
		if _, cached := db.tables.tables[input.ID]; cached {
			db.tables.mu.Unlock()
			t.Fatalf("deleted input table %06d is still cached", input.ID)
		}
	}
	db.tables.mu.Unlock()
	for _, key := range []string{"a", "b", "c"} {
		if value, ok := get(t, db, []byte(key)); !ok || string(value) != "value-"+key+"!!" {
			t.Fatalf("Get(%s) after compaction = %q, %v", key, value, ok)
		}
	}
}

// Compaction policies for driving compaction by hand in tests.
var (
	neverCompact = compaction.CompactionPolicy{L0TargetBytes: 1 << 40, L0FileTrigger: 1 << 30, LevelMultiplier: 2}
	compactL0    = compaction.CompactionPolicy{L0TargetBytes: 1, L0FileTrigger: 1 << 30, LevelMultiplier: 1 << 20}
	compactL1    = compaction.CompactionPolicy{L0TargetBytes: 1, L0FileTrigger: 1 << 30, LevelMultiplier: 2}
)

func compactOnce(t *testing.T, db *DB, policy compaction.CompactionPolicy) {
	t.Helper()
	db.compaction = policy
	if compacted, err := db.compactOneTriggeredLevel(); err != nil || !compacted {
		t.Fatalf("compactOneTriggeredLevel() = %v, %v", compacted, err)
	}
	db.compaction = neverCompact
}

// levelEntries returns "key@seq/tombstone" for every entry stored at level.
func levelEntries(t *testing.T, db *DB, level int) []string {
	t.Helper()
	db.mu.RLock()
	tables := append([]storage.TableMeta(nil), db.manifest.Tables...)
	db.mu.RUnlock()
	var entries []string
	for _, meta := range tables {
		if meta.Level != level {
			continue
		}
		data, err := os.ReadFile(filepath.Join(db.tablesDir, fmt.Sprintf("%06d.sst", meta.ID)))
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := sstable.DecodeSSTable(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range decoded {
			entries = append(entries, fmt.Sprintf("%s@%d/%t", entry.Key, entry.Seq, entry.Tombstone))
		}
	}
	return entries
}

func TestBottommostCompactionDropsTombstonesAndKeepsSequence(t *testing.T) {
	directory := t.TempDir()
	options := Options{DataDir: directory, MemTableMaxSize: 1, CompactionPolicy: neverCompact}
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	// Every write fills the 1-byte memtable, so each becomes an L0 table.
	if err := db.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}

	// L0 -> L1 with nothing below: the tombstone and the value it hid are
	// both dropped, leaving no output table at all.
	compactOnce(t, db, compactL0)
	db.mu.RLock()
	remaining := len(db.manifest.Tables)
	db.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("tables after bottommost compaction = %d, want 0", remaining)
	}
	if files, _ := filepath.Glob(filepath.Join(directory, "tables", "*.sst")); len(files) != 0 {
		t.Fatalf("SSTable files left: %v", files)
	}
	if _, ok := get(t, db, []byte("k")); ok {
		t.Fatal("deleted key is visible after its tombstone was dropped")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// The dropped tombstone carried the highest sequence (2). The manifest
	// keeps it, so sequences are never reused after a restart.
	db, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.lastSequence != 2 {
		t.Fatalf("restored sequence = %d, want 2", db.lastSequence)
	}
	if _, ok := get(t, db, []byte("k")); ok {
		t.Fatal("deleted key is visible after reopen")
	}
}

func TestTombstoneKeptWhileOlderVersionsLiveBelow(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 1, CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	compactOnce(t, db, compactL0) // k=old moves to L1
	compactOnce(t, db, compactL1) // and on to L2

	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	// L0 -> L1 is not bottommost (k=old lives in L2), so the tombstone stays.
	compactOnce(t, db, compactL0)
	if got := fmt.Sprint(levelEntries(t, db, 1)); got != "[k@2/true]" {
		t.Fatalf("L1 entries = %s, want the tombstone kept", got)
	}
	if got := fmt.Sprint(levelEntries(t, db, 2)); got != "[k@1/false]" {
		t.Fatalf("L2 entries = %s, want the old value", got)
	}
	if _, ok := get(t, db, []byte("k")); ok {
		t.Fatal("tombstone did not hide the older value below it")
	}

	// L1 -> L2 is bottommost: tombstone and old value are both dropped.
	compactOnce(t, db, compactL1)
	if got := len(levelEntries(t, db, 1)) + len(levelEntries(t, db, 2)); got != 0 {
		t.Fatalf("%d entries left after bottommost compaction, want 0", got)
	}
	if _, ok := get(t, db, []byte("k")); ok {
		t.Fatal("deleted key reappeared")
	}
}

func TestOpenRestoresSequenceFromManifest(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(testOptions(directory))
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 5; index++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%d", index)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	tablesDir := filepath.Join(directory, "tables")
	manifest, err := storage.ReadManifest(tablesDir)
	if err != nil || manifest.MaxSequence != 5 {
		t.Fatalf("manifest max sequence = %d (error %v), want 5", manifest.MaxSequence, err)
	}

	for _, test := range []struct {
		name        string
		maxSequence uint64
	}{
		{"from manifest", 5},
		{"legacy manifest without max_sequence", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			manifest.MaxSequence = test.maxSequence
			if err := storage.WriteManifest(tablesDir, manifest); err != nil {
				t.Fatal(err)
			}
			db, err := Open(testOptions(directory))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if db.lastSequence != 5 {
				t.Fatalf("restored sequence = %d, want 5", db.lastSequence)
			}
		})
	}
}

func TestWriteBatchAppliesAllOperationsInOrder(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("c"), []byte("to-delete")); err != nil {
		t.Fatal(err)
	}
	var batch Batch
	key, value := []byte("a"), []byte("first")
	batch.Put(key, value)
	key[0], value[0] = 'X', 'X' // the batch copied its input
	batch.Put([]byte("b"), nil) // empty value, not a delete
	batch.Delete([]byte("c"))
	batch.Put([]byte("a"), []byte("second")) // later operation wins
	if batch.Len() != 4 {
		t.Fatalf("Len() = %d, want 4", batch.Len())
	}
	if err := db.Write(&batch); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(&Batch{}); err != nil {
		t.Fatalf("empty Write() error = %v", err)
	}
	check := func(db *DB) {
		t.Helper()
		if value, ok := get(t, db, []byte("a")); !ok || string(value) != "second" {
			t.Fatalf("Get(a) = %q, %v; want second", value, ok)
		}
		if value, ok := get(t, db, []byte("b")); !ok || len(value) != 0 {
			t.Fatalf("Get(b) = %q, %v; want empty value", value, ok)
		}
		if _, ok := get(t, db, []byte("c")); ok {
			t.Fatal("Get(c) found a key the batch deleted")
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(Options{DataDir: directory}) // replayed from the WAL
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check(db)
}

func TestCrashInsideBatchRecoversNoneOfIt(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("before"), []byte("kept")); err != nil {
		t.Fatal(err)
	}
	var batch Batch
	for _, key := range []string{"x", "y", "z"} {
		batch.Put([]byte(key), []byte("batch-value"))
	}
	if err := db.Write(&batch); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash while the batch was being written: its last record
	// is cut short, so only "x" and "y" reached the disk whole.
	path := walPath(filepath.Join(directory, "wal"), 1)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-3); err != nil {
		t.Fatal(err)
	}

	db, err = Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if value, ok := get(t, db, []byte("before")); !ok || string(value) != "kept" {
		t.Fatalf("Get(before) = %q, %v", value, ok)
	}
	for _, key := range []string{"x", "y", "z"} {
		if _, ok := get(t, db, []byte(key)); ok {
			t.Fatalf("key %s of a partly written batch was recovered", key)
		}
	}
}

func TestReadersNeverSeePartOfABatch(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), SyncPolicy: SyncPolicyNever})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Every batch sets a and b to the same, increasing version.
	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for version := 0; ; version++ {
			select {
			case <-stop:
				return
			default:
			}
			var batch Batch
			value := fmt.Appendf(nil, "%09d", version)
			batch.Put([]byte("a"), value)
			batch.Put([]byte("b"), value)
			if err := db.Write(&batch); err != nil {
				t.Errorf("Write() error = %v", err)
				return
			}
		}
	}()
	// Reading a and then b, b can never be older than a: if a reader could
	// see a batch's first insert without its second, b would lag behind.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		a, _ := get(t, db, []byte("a"))
		b, _ := get(t, db, []byte("b"))
		if string(b) < string(a) {
			close(stop)
			<-writerDone
			t.Fatalf("read a=%s then b=%s: saw part of a batch", a, b)
		}
	}
	close(stop)
	<-writerDone
}

func TestRecoveryRespectsMemtableLimit(t *testing.T) {
	directory := t.TempDir()
	walDir := filepath.Join(directory, "wal")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		t.Fatal(err)
	}
	// Four unflushed WALs of ~1 KB each, as left by a crash.
	sequence := uint64(0)
	for id := uint64(1); id <= 4; id++ {
		log, err := wal.Open(walPath(walDir, id))
		if err != nil {
			t.Fatal(err)
		}
		for index := range 10 {
			sequence++
			entry := memtable.Entry{Key: fmt.Appendf(nil, "wal%d-key%d", id, index), Value: bytes.Repeat([]byte{'v'}, 90), Seq: sequence}
			if err := log.AppendEntry(entry); err != nil {
				t.Fatal(err)
			}
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
	}

	const limit = 1500 // full after every second WAL
	db, err := Open(Options{DataDir: directory, MemTableMaxSize: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if size := db.active.table.Size(); size >= limit {
		t.Fatalf("active memtable after recovery holds %d bytes, limit %d", size, limit)
	}
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	db.mu.RLock()
	tables, boundary := len(db.manifest.Tables), db.manifest.MinLiveWALID
	db.mu.RUnlock()
	if tables != 2 || boundary != 5 {
		t.Fatalf("after recovery flushes: %d tables, WAL boundary %d; want 2 tables, boundary 5", tables, boundary)
	}
	for id := uint64(1); id <= 4; id++ {
		if _, err := os.Stat(walPath(walDir, id)); !os.IsNotExist(err) {
			t.Fatalf("flushed WAL %d still exists (stat error %v)", id, err)
		}
	}
	for id := 1; id <= 4; id++ {
		for index := range 10 {
			if _, ok := get(t, db, fmt.Appendf(nil, "wal%d-key%d", id, index)); !ok {
				t.Fatalf("wal%d-key%d lost during recovery", id, index)
			}
		}
	}
	if db.lastSequence != sequence {
		t.Fatalf("sequence = %d, want %d", db.lastSequence, sequence)
	}
}

func TestFlushWritesMemtableToTables(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Flush(); err != nil { // nothing to flush
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	db.mu.RLock()
	tables, activeLen := len(db.manifest.Tables), db.active.table.Len()
	db.mu.RUnlock()
	if tables != 1 || activeLen != 0 {
		t.Fatalf("after Flush: %d tables, %d memtable entries; want 1, 0", tables, activeLen)
	}
	if value, ok := get(t, db, []byte("k")); !ok || string(value) != "v" {
		t.Fatalf("Get(k) = %q, %v", value, ok)
	}
}

func TestCheckpointIsAConsistentIndependentCopy(t *testing.T) {
	directory, checkpoint := t.TempDir(), filepath.Join(t.TempDir(), "checkpoint")
	db, err := Open(Options{DataDir: directory, CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for key, value := range map[string]string{"a": "1", "b": "2"} {
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(checkpoint); err != nil {
		t.Fatal(err)
	}

	// Tables are hard links: same file on disk, no copy.
	db.mu.RLock()
	id := db.manifest.Tables[0].ID
	db.mu.RUnlock()
	name := fmt.Sprintf("%06d.sst", id)
	original, err := os.Stat(filepath.Join(directory, "tables", name))
	if err != nil {
		t.Fatal(err)
	}
	linked, err := os.Stat(filepath.Join(checkpoint, "tables", name))
	if err != nil || !os.SameFile(original, linked) {
		t.Fatalf("checkpoint table is not a hard link of the original (error %v)", err)
	}

	// Change the original afterwards and compact its tables away.
	if err := db.Put([]byte("a"), []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("c"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	compactOnce(t, db, compactL0)
	if _, err := os.Stat(filepath.Join(directory, "tables", name)); !os.IsNotExist(err) {
		t.Fatalf("original table was not compacted away (stat error %v)", err)
	}

	snapshot, err := Open(Options{DataDir: checkpoint})
	if err != nil {
		t.Fatalf("Open(checkpoint) error = %v", err)
	}
	defer snapshot.Close()
	for key, want := range map[string]string{"a": "1", "b": "2"} {
		if value, ok := get(t, snapshot, []byte(key)); !ok || string(value) != want {
			t.Fatalf("checkpoint Get(%s) = %q, %v; want %q", key, value, ok, want)
		}
	}
	if _, ok := get(t, snapshot, []byte("c")); ok {
		t.Fatal("checkpoint contains a write made after it was taken")
	}
	if value, ok := get(t, db, []byte("a")); !ok || string(value) != "changed" {
		t.Fatalf("original Get(a) = %q, %v", value, ok)
	}
}

func TestCheckpointRefusesNonEmptyDirectory(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	target := t.TempDir()
	if err := os.WriteFile(filepath.Join(target, "existing"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(target); !errors.Is(err, ErrCheckpointExists) {
		t.Fatalf("Checkpoint() error = %v, want %v", err, ErrCheckpointExists)
	}
}

func TestCheckpointCopiesWhenLinkingFails(t *testing.T) {
	directory, checkpoint := t.TempDir(), filepath.Join(t.TempDir(), "checkpoint")
	db, err := Open(Options{DataDir: directory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	linkFile = func(string, string) error { return errors.New("cross-device link") }
	t.Cleanup(func() { linkFile = os.Link })
	if err := db.Checkpoint(checkpoint); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(checkpoint, "tables", "*.sst"))
	if len(files) != 1 {
		t.Fatalf("checkpoint tables = %v", files)
	}
	copied, _ := os.Stat(files[0])
	original, _ := os.Stat(filepath.Join(directory, "tables", filepath.Base(files[0])))
	if os.SameFile(copied, original) {
		t.Fatal("expected a copy, got a link")
	}
	snapshot, err := Open(Options{DataDir: checkpoint})
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if value, ok := get(t, snapshot, []byte("k")); !ok || string(value) != "v" {
		t.Fatalf("checkpoint Get(k) = %q, %v", value, ok)
	}
}

func scanAll(t *testing.T, db *DB, start, end []byte) []string {
	t.Helper()
	it, err := db.Scan(start, end)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestScanMatchesReference(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	random := rand.New(rand.NewSource(11))
	reference := map[string]string{}
	for step := range 3000 {
		key := fmt.Sprintf("key-%04d", random.Intn(300))
		if random.Intn(5) == 0 {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatal(err)
			}
			delete(reference, key)
		} else {
			value := fmt.Sprintf("v%d", step)
			if err := db.Put([]byte(key), []byte(value)); err != nil {
				t.Fatal(err)
			}
			reference[key] = value
		}
	}
	// Data now spans SSTables at several levels, frozen and active memtables.
	if err := db.WaitForFlushes(); err != nil {
		t.Fatal(err)
	}
	for _, bounds := range [][2]string{
		{"", ""}, {"key-0100", "key-0200"}, {"key-0250", ""}, {"", "key-0050"},
		{"key-0150", "key-0150"}, {"zzz", ""}, {"key-0123x", "key-0130"},
	} {
		var start, end []byte
		if bounds[0] != "" {
			start = []byte(bounds[0])
		}
		if bounds[1] != "" {
			end = []byte(bounds[1])
		}
		var want []string
		for key, value := range reference {
			if key >= bounds[0] && (bounds[1] == "" || key < bounds[1]) {
				want = append(want, key+"="+value)
			}
		}
		sort.Strings(want)
		got := scanAll(t, db, start, end)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("Scan(%q, %q) returned %d keys, want %d\ngot  %v\nwant %v", bounds[0], bounds[1], len(got), len(want), got, want)
		}
	}
}

func TestScanSeesASnapshot(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, key := range []string{"a", "b", "c"} {
		if err := db.Put([]byte(key), []byte("old-"+key)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	it, err := db.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Change everything after the scan started, and compact the scan's
	// table away in the background: deletion must wait for the scan.
	if err := db.Put([]byte("a"), []byte("new-a")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("d"), []byte("new-d")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	compacted := make(chan error, 1)
	go func() {
		db.compaction = compactL0
		_, err := db.compactOneTriggeredLevel()
		compacted <- err
	}()

	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[a=old-a b=old-b c=old-c]" {
		t.Fatalf("snapshot scan = %v", got)
	}
	select {
	case <-compacted:
		t.Fatal("compaction finished while the scan still pinned its tables")
	case <-time.After(50 * time.Millisecond):
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-compacted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not finish after the scan closed")
	}
	if got := scanAll(t, db, nil, nil); fmt.Sprint(got) != "[a=new-a c=old-c d=new-d]" {
		t.Fatalf("scan after changes = %v", got)
	}
}

func TestScanReportsCorruptBlock(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir(), CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("key"), []byte("value-to-corrupt")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	corruptTableHolding(t, db, "value-to-corrupt")
	// Scan reads each table's first block to position itself, so damage
	// there is reported by Scan; damage further in is reported by Err.
	it, err := db.Scan(nil, nil)
	if err == nil {
		defer it.Close()
		for it.Next() {
		}
		err = it.Err()
	}
	if !errors.Is(err, sstable.ErrChecksumMismatch) {
		t.Fatalf("scan error = %v, want %v", err, sstable.ErrChecksumMismatch)
	}
}

// levelTables returns the tables at level, sorted by smallest key.
func levelTables(db *DB, level int) []storage.TableMeta {
	db.mu.RLock()
	defer db.mu.RUnlock()
	var tables []storage.TableMeta
	for _, table := range db.manifest.Tables {
		if table.Level == level {
			tables = append(tables, table)
		}
	}
	sort.Slice(tables, func(i, j int) bool { return bytes.Compare(tables[i].Smallest, tables[j].Smallest) < 0 })
	return tables
}

func openSplitTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(Options{DataDir: t.TempDir(), MemTableMaxSize: 64 << 10, TargetFileSize: 4 << 10, CompactionPolicy: neverCompact})
	if err != nil {
		t.Fatal(err)
	}
	for index := range 2000 {
		if err := db.Put(fmt.Appendf(nil, "key-%05d", index), bytes.Repeat([]byte{'v'}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestCompactionSplitsOutputIntoTargetSizedFiles(t *testing.T) {
	db := openSplitTestDB(t)
	defer db.Close()
	compactOnce(t, db, compactL0)

	tables := levelTables(db, 1)
	if len(tables) < 20 {
		t.Fatalf("L1 has %d files, want the ~230 KB output split into 4 KB files", len(tables))
	}
	for index, table := range tables {
		if table.Size > 2*uint64(db.options.TargetFileSize) {
			t.Fatalf("L1 file %06d is %d bytes, target %d", table.ID, table.Size, db.options.TargetFileSize)
		}
		if index > 0 && bytes.Compare(tables[index-1].Largest, table.Smallest) >= 0 {
			t.Fatalf("L1 files %06d and %06d overlap", tables[index-1].ID, table.ID)
		}
	}
	if got := len(scanAll(t, db, nil, nil)); got != 2000 {
		t.Fatalf("scan after split compaction found %d keys, want 2000", got)
	}
}

func TestCompactionPointerRotatesThroughLevel(t *testing.T) {
	db := openSplitTestDB(t)
	defer db.Close()
	compactOnce(t, db, compactL0)
	before := levelTables(db, 1)

	// The first L1 -> L2 compaction moves the lowest file.
	compactOnce(t, db, compactL1)
	if moved := levelTables(db, 2); len(moved) != 1 || !bytes.Equal(moved[0].Smallest, before[0].Smallest) {
		t.Fatalf("first L1 compaction moved %v, want the file starting at %q", moved, before[0].Smallest)
	}

	// New keys land at the low end of L1 again. Without a pointer the next
	// compaction would pick them; with it, it continues after the last file.
	if err := db.Put([]byte("key-00000-new"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	compactOnce(t, db, compactL0)
	compactOnce(t, db, compactL1)
	var found bool
	for _, table := range levelTables(db, 2) {
		found = found || bytes.Equal(table.Smallest, before[1].Smallest)
	}
	if !found {
		t.Fatalf("second L1 compaction did not move the next file (starting at %q)", before[1].Smallest)
	}
}

// failingCreateStorage fails the Nth CreateTable call.
type failingCreateStorage struct {
	compactableStorage
	calls, failAt int
}

func (s *failingCreateStorage) CreateTable() (*storage.PendingTable, error) {
	s.calls++
	if s.calls == s.failAt {
		return nil, errors.New("injected create failure")
	}
	return s.compactableStorage.CreateTable()
}

func TestFailedSplitCompactionRemovesItsOutputs(t *testing.T) {
	db := openSplitTestDB(t)
	defer db.Close()
	db.mu.RLock()
	manifestBefore := fmt.Sprint(db.manifest.Tables)
	db.mu.RUnlock()
	filesBefore, _ := filepath.Glob(filepath.Join(db.tablesDir, "*.sst"))

	db.flushStorage = &failingCreateStorage{compactableStorage: db.flushStorage.(compactableStorage), failAt: 5}
	db.compaction = compactL0
	if _, err := db.compactOneTriggeredLevel(); err == nil {
		t.Fatal("compaction succeeded despite the injected failure")
	}
	db.compaction = neverCompact
	filesAfter, _ := filepath.Glob(filepath.Join(db.tablesDir, "*.sst"))
	if len(filesAfter) != len(filesBefore) {
		t.Fatalf("%d table files before, %d after a failed compaction", len(filesBefore), len(filesAfter))
	}
	db.mu.RLock()
	manifestAfter := fmt.Sprint(db.manifest.Tables)
	db.mu.RUnlock()
	if manifestAfter != manifestBefore {
		t.Fatal("manifest changed after a failed compaction")
	}
}

// waitForPending waits until n write requests are queued behind the leader.
func waitForPending(t *testing.T, db *DB, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		db.writeMu.Lock()
		queued := len(db.pending)
		db.writeMu.Unlock()
		if queued >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("fewer than %d write requests queued", n)
}

func TestFlushWaitsForRotationWhenNotGroupLeader(t *testing.T) {
	db, err := Open(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-registered first: the hooks are released before Close,
	// so a failing test cannot leave the write leader blocked forever.
	t.Cleanup(func() { _ = db.Close() })

	// 1. A write leads a group and is held in its WAL append.
	appendStarted, releaseAppend := make(chan struct{}), make(chan struct{})
	var releaseAppendOnce sync.Once
	t.Cleanup(func() { releaseAppendOnce.Do(func() { close(releaseAppend) }) })
	var appendCalls atomic.Int32
	db.appendEntryHook = func(log *wal.WAL, entry memtable.Entry) error {
		if appendCalls.Add(1) == 1 {
			close(appendStarted)
			<-releaseAppend
		}
		return log.AppendEntry(entry)
	}
	go func() { _ = db.Put([]byte("first"), []byte("1")) }()
	<-appendStarted

	// 2. A write and then a Flush queue behind it, so the write leads the
	// next group and the Flush is a follower in that group.
	go func() { _ = db.Put([]byte("second"), []byte("2")) }()
	waitForPending(t, db, 1)
	flushDone := make(chan error, 1)
	go func() { flushDone <- db.Flush() }()
	waitForPending(t, db, 2)

	// 3. Hold the rotation that the Flush asked for.
	rotationStarted, releaseRotation := make(chan struct{}), make(chan struct{})
	var releaseRotationOnce sync.Once
	t.Cleanup(func() { releaseRotationOnce.Do(func() { close(releaseRotation) }) })
	db.newStateHook = func(id uint64, existing *wal.WAL) (*memTableState, error) {
		close(rotationStarted)
		<-releaseRotation
		return db.newState(id, existing)
	}
	releaseAppendOnce.Do(func() { close(releaseAppend) })
	select {
	case <-rotationStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the group with the Flush request never rotated")
	}

	// Flush must not return while the memtable it must flush is unrotated.
	select {
	case err := <-flushDone:
		t.Fatalf("Flush returned (err %v) before its rotation finished", err)
	case <-time.After(200 * time.Millisecond):
	}
	releaseRotationOnce.Do(func() { close(releaseRotation) })
	if err := <-flushDone; err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	db.mu.RLock()
	activeLen, frozen := db.active.table.Len(), len(db.frozenMemtables)
	db.mu.RUnlock()
	if activeLen != 0 || frozen != 0 {
		t.Fatalf("after Flush: active memtable has %d entries, %d frozen; want 0, 0", activeLen, frozen)
	}
}
