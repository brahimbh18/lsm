package engine

import (
	"fmt"
	"os"
	"runtime"
	"testing"

	"lsm/internal/storage/compaction"
)

// measureMemory runs fn and reports the bytes it allocated and the peak heap
// growth above the starting live heap, sampled while fn runs.
func measureMemory(fn func()) (allocated, peak uint64) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	stop, done := make(chan struct{}), make(chan struct{})
	var highest uint64
	go func() {
		defer close(done)
		var stats runtime.MemStats
		for {
			select {
			case <-stop:
				return
			default:
			}
			runtime.ReadMemStats(&stats)
			highest = max(highest, stats.HeapAlloc)
		}
	}()
	fn()
	close(stop)
	<-done
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, highest - min(highest, before.HeapAlloc)
}

// TestMeasureFlushAndCompactionMemory reports memory use of one real 16 MiB
// flush and one compaction of four overlapping 16 MiB L0 tables. It is a
// measurement, not a check; run it with
//
//	LSM_MEASURE_MEMORY=1 go test ./internal/engine -run TestMeasureFlushAndCompactionMemory -v
func TestMeasureFlushAndCompactionMemory(t *testing.T) {
	if os.Getenv("LSM_MEASURE_MEMORY") == "" {
		t.Skip("set LSM_MEASURE_MEMORY=1 to run")
	}
	const memtableSize = 16 * 1024 * 1024
	db, err := Open(Options{
		DataDir:         t.TempDir(),
		MemTableMaxSize: memtableSize,
		SyncPolicy:      SyncPolicyNever,
		// Never compact automatically; the test triggers compaction itself.
		CompactionPolicy: compaction.CompactionPolicy{L0TargetBytes: 1 << 62, L0FileTrigger: 1 << 30, LevelMultiplier: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	value := make([]byte, 100)
	mib := func(bytes uint64, base float64) string {
		return fmt.Sprintf("%7.1f MiB (%5.1fx)", float64(bytes)/(1<<20), float64(bytes)/base)
	}
	// Four memtables with interleaved keys, so the four L0 tables overlap.
	for table := range 4 {
		index := 0
		putNext := func() {
			key := fmt.Appendf(nil, "key-%09d", index*4+table)
			if err := db.Put(key, value); err != nil {
				t.Fatal(err)
			}
			index++
		}
		// Fill to just below the threshold; the final Put rotates and flushes.
		for db.active.table.Size()+len("key-000000000")+len(value) < memtableSize {
			putNext()
		}
		allocated, peak := measureMemory(func() {
			putNext()
			if err := db.WaitForFlushes(); err != nil {
				t.Fatal(err)
			}
		})
		if table == 0 {
			t.Logf("FLUSH      16 MiB memtable: allocated %s  peak %s", mib(allocated, memtableSize), mib(peak, memtableSize))
		}
	}

	db.mu.RLock()
	var inputBytes uint64
	for _, table := range db.manifest.Tables {
		inputBytes += table.Size
	}
	db.mu.RUnlock()
	db.compaction = compaction.CompactionPolicy{L0TargetBytes: 1 << 62, L0FileTrigger: 4, LevelMultiplier: 10}
	allocated, peak := measureMemory(func() {
		if _, err := db.compactOneTriggeredLevel(); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("COMPACTION %4.0f MiB input:  allocated %s  peak %s", float64(inputBytes)/(1<<20),
		mib(allocated, float64(inputBytes)), mib(peak, float64(inputBytes)))
}
