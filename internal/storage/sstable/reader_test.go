package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"testing"

	"lsm/internal/memtable"
	"lsm/internal/storage/filter"
)

// buildTable builds a multi-block table with keys key-0000, key-0002, ...
// (even numbers only) so odd keys fall in gaps, plus one tombstone.
func buildTable(t *testing.T, count int) ([]byte, []memtable.Entry) {
	t.Helper()
	table := memtable.New(0)
	for index := 0; index < count; index++ {
		entry := memtable.Entry{
			Key:   []byte(fmt.Sprintf("key-%04d", index*2)),
			Value: bytes.Repeat([]byte{byte('a' + index%26)}, 100),
			Seq:   uint64(index + 1),
		}
		if index == count/2 {
			entry.Value, entry.Tombstone = nil, true
		}
		if err := table.PutEntry(entry); err != nil {
			t.Fatal(err)
		}
	}
	built, err := NewBuilder().Build(table)
	if err != nil {
		t.Fatal(err)
	}
	return built.Data, table.Entries()
}

func TestReaderGetFindsEveryKeyAndRejectsGaps(t *testing.T) {
	data, entries := buildTable(t, 200)
	reader := mustReader(t, data)
	if len(reader.index) < 5 {
		t.Fatalf("block count = %d, want several blocks", len(reader.index))
	}
	for _, want := range entries {
		got, ok, err := reader.Get(want.Key)
		if err != nil || !ok {
			t.Fatalf("Get(%q) = %v, %v", want.Key, ok, err)
		}
		if got.Seq != want.Seq || got.Tombstone != want.Tombstone || !bytes.Equal(got.Value, want.Value) {
			t.Fatalf("Get(%q) = %+v, want %+v", want.Key, got, want)
		}
	}
	for _, missing := range []string{"a", "key-0001", "key-0199", "key-9999", "z"} {
		if _, ok, err := reader.Get([]byte(missing)); ok || err != nil {
			t.Fatalf("Get(%q) = %v, %v; want not found", missing, ok, err)
		}
	}
}

func TestReaderEntriesAndKeyRange(t *testing.T) {
	data, entries := buildTable(t, 200)
	reader := mustReader(t, data)
	got, err := reader.Entries()
	if err != nil || len(got) != len(entries) {
		t.Fatalf("Entries() = %d entries, %v; want %d", len(got), err, len(entries))
	}
	for index := range entries {
		if !bytes.Equal(got[index].Key, entries[index].Key) || got[index].Seq != entries[index].Seq {
			t.Fatalf("entry %d = %+v, want %+v", index, got[index], entries[index])
		}
	}
	smallest, largest, err := reader.KeyRange()
	if err != nil || string(smallest) != "key-0000" || string(largest) != "key-0398" {
		t.Fatalf("KeyRange() = %q, %q, %v", smallest, largest, err)
	}
	if sequence, err := MaxSequence(data); err != nil || sequence != 200 {
		t.Fatalf("MaxSequence() = %d, %v; want 200", sequence, err)
	}
}

func TestReaderEmptyTable(t *testing.T) {
	built, err := NewBuilder().Build(memtable.New(0))
	if err != nil {
		t.Fatal(err)
	}
	if want := FooterSize + filter.Build(nil).SizeBytes(); len(built.Data) != want {
		t.Fatalf("empty table size = %d, want %d (empty filter and footer)", len(built.Data), want)
	}
	reader := mustReader(t, built.Data)
	if _, ok, err := reader.Get([]byte("key")); ok || err != nil {
		t.Fatalf("Get() = %v, %v", ok, err)
	}
	if smallest, largest, err := reader.KeyRange(); smallest != nil || largest != nil || err != nil {
		t.Fatalf("KeyRange() = %q, %q, %v", smallest, largest, err)
	}
}

// countingReaderAt records how many bytes a reader pulls from the file.
type countingReaderAt struct {
	data []byte
	read atomic.Int64
}

func (c *countingReaderAt) ReadAt(buffer []byte, offset int64) (int, error) {
	n, err := bytes.NewReader(c.data).ReadAt(buffer, offset)
	c.read.Add(int64(n))
	return n, err
}

func TestReaderGetReadsOneBlock(t *testing.T) {
	data, _ := buildTable(t, 2000)
	source := &countingReaderAt{data: data}
	reader, err := NewReader(source, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	opened := source.read.Load()
	if _, ok, err := reader.Get([]byte("key-2000")); !ok || err != nil {
		t.Fatalf("Get() = %v, %v", ok, err)
	}
	perGet := source.read.Load() - opened
	if perGet > MaxBlockSize+BlockTrailerSize {
		t.Fatalf("Get read %d bytes, want at most one block (%d)", perGet, MaxBlockSize+BlockTrailerSize)
	}
	if opened+perGet > int64(len(data))/4 {
		t.Fatalf("open+Get read %d of %d bytes; want a small fraction", opened+perGet, len(data))
	}
}

func TestReaderDetectsCorruption(t *testing.T) {
	clean, _ := buildTable(t, 200)
	mutate := func(change func([]byte)) []byte {
		data := bytes.Clone(clean)
		change(data)
		return data
	}
	footer := len(clean) - FooterSize
	index := mustReader(t, clean).index
	lastBlock := index[len(index)-1]
	filterOffset := int(lastBlock.Offset+lastBlock.Size) + BlockTrailerSize
	indexOffset := int(binary.BigEndian.Uint64(clean[footer : footer+8]))

	t.Run("block byte flipped", func(t *testing.T) {
		data := mutate(func(data []byte) { data[20] ^= 0xff })
		reader := mustReader(t, data) // footer and index are intact
		if _, _, err := reader.Get([]byte("key-0000")); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Get() error = %v, want %v", err, ErrChecksumMismatch)
		}
		if _, err := reader.Entries(); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Entries() error = %v, want %v", err, ErrChecksumMismatch)
		}
	})
	for _, test := range []struct {
		name string
		data []byte
		want error
	}{
		{"index byte flipped", mutate(func(data []byte) { data[indexOffset+3] ^= 0xff }), ErrChecksumMismatch},
		{"filter byte flipped", mutate(func(data []byte) { data[filterOffset+20] ^= 0xff }), ErrChecksumMismatch},
		{"bad magic", mutate(func(data []byte) { data[len(data)-1] ^= 0xff }), ErrNotSSTable},
		{"unknown version", mutate(func(data []byte) { data[footer+35] = 9 }), ErrUnsupportedVersion},
		{"truncated", clean[:len(clean)-1], ErrNotSSTable},
		{"too short", clean[:FooterSize-1], ErrMalformedRecord},
		{"index offset moved", mutate(func(data []byte) { data[footer+7]++ }), ErrMalformedRecord},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewReader(bytes.NewReader(test.data), int64(len(test.data))); !errors.Is(err, test.want) {
				t.Fatalf("NewReader() error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestIterFromStartsAtFirstKeyAtOrAfterStart(t *testing.T) {
	data, entries := buildTable(t, 200) // keys key-0000, key-0002, ..., key-0398
	reader := mustReader(t, data)
	for _, test := range []struct{ start, first string }{
		{"", "key-0000"}, {"key-0000", "key-0000"}, {"key-0101", "key-0102"},
		{"key-0250", "key-0250"}, {"key-0398", "key-0398"},
	} {
		it := reader.IterFrom([]byte(test.start))
		if !it.Next() || string(it.Entry().Key) != test.first {
			t.Fatalf("IterFrom(%q) first key = %q, want %q (err %v)", test.start, it.Entry().Key, test.first, it.Err())
		}
		count := 1
		for it.Next() {
			count++
		}
		if want := len(entries) - sort.Search(len(entries), func(i int) bool { return string(entries[i].Key) >= test.start }); count != want || it.Err() != nil {
			t.Fatalf("IterFrom(%q) yielded %d entries, want %d (err %v)", test.start, count, want, it.Err())
		}
	}
	if it := reader.IterFrom([]byte("zzz")); it.Next() {
		t.Fatalf("IterFrom past the end yielded %q", it.Entry().Key)
	}
}

// TestFilterSkipsBlockReadsForAbsentKeys counts bytes read: absent keys that
// fall inside the table's key range should almost never read a block.
func TestFilterSkipsBlockReadsForAbsentKeys(t *testing.T) {
	data, _ := buildTable(t, 2000) // keys key-0000, key-0002, ...
	source := &countingReaderAt{data: data}
	reader, err := NewReader(source, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	opened := source.read.Load()
	blockReads := 0
	for index := range 2000 {
		before := source.read.Load()
		key := fmt.Appendf(nil, "key-%04d", index*2+1) // odd: never in the table
		if _, ok, err := reader.Get(key); ok || err != nil {
			t.Fatalf("Get(%s) = %v, %v", key, ok, err)
		}
		if source.read.Load() > before {
			blockReads++
		}
	}
	if blockReads > 30 { // about 0.39% of 2000 is 8
		t.Fatalf("%d of 2000 absent-key lookups read a block (opened with %d bytes)", blockReads, opened)
	}
	t.Logf("%d of 2000 absent-key lookups read a block", blockReads)
}
