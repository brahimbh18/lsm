package engine

import (
	"fmt"
	"math/rand"
	"testing"

	"lsm/internal/storage/compaction"
)

// BenchmarkGetFromSSTables reads random keys that live only in SSTables:
// 16 MiB of data in four 4 MiB L0 tables, with nothing left in memtables.
func BenchmarkGetFromSSTables(b *testing.B) {
	db, err := Open(Options{
		DataDir:          b.TempDir(),
		MemTableMaxSize:  4 * 1024 * 1024,
		SyncPolicy:       SyncPolicyNever,
		CompactionPolicy: compaction.CompactionPolicy{L0TargetBytes: 1 << 62, L0FileTrigger: 1 << 30, LevelMultiplier: 10},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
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
	// Read only keys that were flushed, so every hit comes from an SSTable.
	db.mu.RLock()
	flushed := keys - db.active.table.Len()
	db.mu.RUnlock()
	random := rand.New(rand.NewSource(1))

	for b.Loop() {
		key := fmt.Appendf(nil, "key-%09d", random.Intn(flushed))
		if _, ok, err := db.Get(key); err != nil || !ok {
			b.Fatalf("Get(%s) = %v, %v", key, ok, err)
		}
	}
}
