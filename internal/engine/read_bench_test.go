package engine

import (
	"fmt"
	"math/rand"
	"testing"

	"lsm/internal/storage/compaction"
)

// openBenchDB fills 16 MiB of data into four 4 MiB L0 tables, with nothing
// left in memtables, and returns the DB and the number of flushed keys.
func openBenchDB(b *testing.B) (*DB, int) {
	b.Helper()
	db, err := Open(Options{
		DataDir:          b.TempDir(),
		MemTableMaxSize:  4 * 1024 * 1024,
		SyncPolicy:       SyncPolicyNever,
		CompactionPolicy: compaction.CompactionPolicy{L0TargetBytes: 1 << 40, L0FileTrigger: 1 << 30, LevelMultiplier: 10},
	})
	if err != nil {
		b.Fatal(err)
	}
	value := make([]byte, 100)
	keys := 0
	for db.FlushStats().MemTablesFrozen < 4 {
		if err := db.Put(fmt.Appendf(nil, "key-%09d", keys), value); err != nil {
			b.Fatal(err)
		}
		keys++
	}
	if err := db.WaitForFlushes(); err != nil {
		b.Fatal(err)
	}
	db.mu.RLock()
	flushed := keys - db.active.table.Len()
	db.mu.RUnlock()
	return db, flushed
}

// BenchmarkGetFromSSTables reads random keys that live only in SSTables.
func BenchmarkGetFromSSTables(b *testing.B) {
	db, flushed := openBenchDB(b)
	defer db.Close()
	random := rand.New(rand.NewSource(1))
	for b.Loop() {
		key := fmt.Appendf(nil, "key-%09d", random.Intn(flushed))
		if _, ok, err := db.Get(key); err != nil || !ok {
			b.Fatalf("Get(%s) = %v, %v", key, ok, err)
		}
	}
}

// BenchmarkGetMissingFromSSTables reads keys that do not exist but fall
// inside a table's key range, so the key range alone cannot rule them out.
func BenchmarkGetMissingFromSSTables(b *testing.B) {
	db, flushed := openBenchDB(b)
	defer db.Close()
	random := rand.New(rand.NewSource(1))
	for b.Loop() {
		key := fmt.Appendf(nil, "key-%09d-missing", random.Intn(flushed-1))
		if _, ok, err := db.Get(key); err != nil || ok {
			b.Fatalf("Get(%s) = %v, %v", key, ok, err)
		}
	}
}
