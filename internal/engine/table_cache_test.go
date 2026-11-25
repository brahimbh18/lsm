package engine

import (
	"errors"
	"os"
	"testing"

	"lsm/internal/memtable"
	"lsm/internal/storage"
	"lsm/internal/storage/sstable"
)

// newTestTableCache writes count one-entry tables and returns a cache over
// them plus a counter of file opens.
func newTestTableCache(t *testing.T, capacity, count int) (*tableCache, []uint64, *int) {
	t.Helper()
	store, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]uint64, 0, count)
	for range count {
		result, _, err := store.WriteTable(func(writer *sstable.Writer) error {
			return writer.Add(memtable.Entry{Key: []byte("key"), Value: []byte("value"), Seq: 1})
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, result.ID)
	}
	opens := new(int)
	cache := newTableCache(capacity, func(id uint64) (*storage.Table, error) {
		*opens++
		return store.OpenTable(id)
	})
	return cache, ids, opens
}

func readKey(entry *cachedTable) error {
	_, _, err := entry.table.Get([]byte("key"))
	return err
}

func TestTableCacheReusesOpenTables(t *testing.T) {
	cache, ids, opens := newTestTableCache(t, 4, 1)
	for range 3 {
		entry, err := cache.acquire(ids[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := readKey(entry); err != nil {
			t.Fatal(err)
		}
		cache.release(entry)
	}
	if *opens != 1 {
		t.Fatalf("opens = %d, want 1", *opens)
	}
}

func TestTableCacheEvictsLeastRecentlyUsed(t *testing.T) {
	cache, ids, opens := newTestTableCache(t, 2, 3)
	use := func(id uint64) {
		entry, err := cache.acquire(id)
		if err != nil {
			t.Fatal(err)
		}
		cache.release(entry)
	}
	use(ids[0])
	use(ids[1])
	use(ids[0]) // ids[0] is now more recent than ids[1]
	use(ids[2]) // evicts ids[1]
	if *opens != 3 {
		t.Fatalf("opens = %d, want 3", *opens)
	}
	use(ids[0]) // still cached
	if *opens != 3 {
		t.Fatalf("opens after hit = %d, want 3", *opens)
	}
	use(ids[1]) // was evicted, reopened
	if *opens != 4 {
		t.Fatalf("opens after evicted table = %d, want 4", *opens)
	}
}

func TestTableCacheKeepsTableOpenWhileInUse(t *testing.T) {
	cache, ids, _ := newTestTableCache(t, 4, 1)
	entry, err := cache.acquire(ids[0])
	if err != nil {
		t.Fatal(err)
	}
	cache.evict(ids[0]) // e.g. compaction removed the table
	if err := readKey(entry); err != nil {
		t.Fatalf("read after evict while in use error = %v", err)
	}
	cache.release(entry) // last user: now closed
	if err := readKey(entry); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after release error = %v, want %v", err, os.ErrClosed)
	}
}

func TestTableCacheStopsCachingAfterClose(t *testing.T) {
	cache, ids, opens := newTestTableCache(t, 4, 1)
	cache.close()
	for range 2 {
		entry, err := cache.acquire(ids[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := readKey(entry); err != nil {
			t.Fatal(err)
		}
		cache.release(entry)
		if err := readKey(entry); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("uncached table not closed on release: %v", err)
		}
	}
	if *opens != 2 {
		t.Fatalf("opens = %d, want 2", *opens)
	}
}
