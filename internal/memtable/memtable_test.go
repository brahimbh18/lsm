package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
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
		if &entry.Value[0] != &table.head.next[0].entry.Value[0] {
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

// TestSkipListMatchesReference applies random inserts, overwrites, and
// tombstones and checks lookups, order, length, and size against a map.
func TestSkipListMatchesReference(t *testing.T) {
	random := rand.New(rand.NewSource(3))
	table := New(0)
	reference := map[string]Entry{}
	for seq := uint64(1); seq <= 20000; seq++ {
		entry := Entry{
			Key:   fmt.Appendf(nil, "key-%04d", random.Intn(5000)),
			Value: bytes.Repeat([]byte{'v'}, random.Intn(20)),
			Seq:   seq,
		}
		if random.Intn(8) == 0 {
			entry.Value, entry.Tombstone = nil, true
		}
		if err := table.PutEntry(entry); err != nil {
			t.Fatal(err)
		}
		reference[string(entry.Key)] = entry
	}

	keys := make([]string, 0, len(reference))
	size := 0
	for key, entry := range reference {
		keys = append(keys, key)
		size += len(entry.Key) + len(entry.Value)
	}
	sort.Strings(keys)
	if table.Len() != len(keys) || table.Size() != size {
		t.Fatalf("Len() = %d, Size() = %d; want %d, %d", table.Len(), table.Size(), len(keys), size)
	}
	entries := table.Entries()
	for index, key := range keys {
		want := reference[key]
		if got := entries[index]; string(got.Key) != key || got.Seq != want.Seq || got.Tombstone != want.Tombstone || !bytes.Equal(got.Value, want.Value) {
			t.Fatalf("entry %d = %+v, want %+v", index, got, want)
		}
		got, ok := table.Lookup([]byte(key))
		if !ok || got.Seq != want.Seq {
			t.Fatalf("Lookup(%q) = %+v, %v", key, got, ok)
		}
	}
	for _, missing := range []string{"", "a", "key-5000", "key-0000x", "z"} {
		if _, ok := reference[missing]; ok {
			continue
		}
		if _, ok := table.Lookup([]byte(missing)); ok {
			t.Fatalf("Lookup(%q) found a missing key", missing)
		}
	}
}

func TestLookupReturnsCopiesAndFreezeBlocksWrites(t *testing.T) {
	table := New(0)
	key, value := []byte("key"), []byte("value")
	if err := table.Put(key, value); err != nil {
		t.Fatal(err)
	}
	key[0], value[0] = 'X', 'X' // the table must have copied its input
	entry, ok := table.Lookup([]byte("key"))
	if !ok || string(entry.Value) != "value" {
		t.Fatalf("Lookup() = %+v, %v", entry, ok)
	}
	entry.Value[0] = 'X' // and Lookup must return a copy
	if again, _ := table.Get([]byte("key")); string(again) != "value" {
		t.Fatalf("Get() after modifying a Lookup result = %q", again)
	}
	table.Freeze()
	if err := table.Put([]byte("other"), nil); err != ErrImmutable {
		t.Fatalf("Put() on frozen table error = %v, want %v", err, ErrImmutable)
	}
}

// BenchmarkPutRandomKeys inserts n random keys into an empty table per
// iteration, like the server under redis-benchmark -r.
func BenchmarkPutRandomKeys(b *testing.B) {
	for _, n := range []int{5000, 20000, 50000, 100000} {
		keys := make([][]byte, n)
		random := rand.New(rand.NewSource(1))
		for index := range keys {
			keys[index] = fmt.Appendf(nil, "key:%012d", random.Intn(1000000))
		}
		value := make([]byte, 100)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for b.Loop() {
				table := New(0)
				for _, key := range keys {
					_ = table.Put(key, value)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/insert")
		})
	}
}

func TestRangeReturnsCopiesWithinBounds(t *testing.T) {
	table := New(0)
	for _, key := range []string{"a", "b", "c", "d"} {
		if err := table.Put([]byte(key), []byte("v"+key)); err != nil {
			t.Fatal(err)
		}
	}
	keys := func(entries []Entry) (out string) {
		for _, entry := range entries {
			out += string(entry.Key)
		}
		return out
	}
	for _, test := range []struct {
		start, end []byte
		want       string
	}{
		{nil, nil, "abcd"}, {[]byte("b"), []byte("d"), "bc"}, {[]byte("bb"), nil, "cd"}, {[]byte("e"), nil, ""},
	} {
		if got := keys(table.Range(test.start, test.end)); got != test.want {
			t.Fatalf("Range(%q, %q) = %q, want %q", test.start, test.end, got, test.want)
		}
	}
	entries := table.Range(nil, nil)
	entries[0].Value[0] = 'X'
	if value, _ := table.Get([]byte("a")); string(value) != "va" {
		t.Fatal("Range returned memory shared with the table")
	}
}
