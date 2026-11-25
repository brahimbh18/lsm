package memtable

import (
	"testing"
)

func TestPutEntryPreservesSequence(t *testing.T) {
	table := New(1024)
	if err := table.PutEntry(Entry{Key: []byte("key"), Value: []byte("value"), Seq: 11}); err != nil {
		t.Fatal(err)
	}
	entries := table.Entries()
	if len(entries) != 1 || entries[0].Seq != 11 {
		t.Fatalf("entries = %+v", entries)
	}
}

func TestAllYieldsEntriesInKeyOrderWithoutCopying(t *testing.T) {
	table := New(0)
	for _, key := range []string{"c", "a", "b"} {
		if err := table.Put([]byte(key), []byte("value-"+key)); err != nil {
			t.Fatal(err)
		}
	}
	var keys string
	for entry := range table.All() {
		keys += string(entry.Key)
	}
	if keys != "abc" {
		t.Fatalf("All() keys = %q, want abc", keys)
	}
	for entry := range table.All() {
		if &entry.Value[0] != &table.entries[0].Value[0] {
			t.Fatal("All() copied the value")
		}
		break // early exit must release the read lock
	}
	if err := table.Put([]byte("d"), nil); err != nil {
		t.Fatalf("Put() after early-exit iteration error = %v", err)
	}
	if table.Len() != 4 {
		t.Fatalf("Len() = %d, want 4", table.Len())
	}
}
