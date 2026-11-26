package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"

	"lsm/internal/memtable"
	"lsm/internal/storage/filter"
)

func TestEncodeRecord(t *testing.T) {
	tests := []struct {
		name  string
		entry memtable.Entry
	}{
		{name: "empty", entry: memtable.Entry{}},
		{name: "normal", entry: memtable.Entry{Key: []byte("cat"), Value: []byte("black"), Seq: 42}},
		{name: "tombstone", entry: memtable.Entry{Key: []byte("cat"), Seq: 43, Tombstone: true}},
		{name: "large", entry: memtable.Entry{Key: bytes.Repeat([]byte{'k'}, 256), Value: bytes.Repeat([]byte{'v'}, 512)}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoded := EncodeRecord(test.entry)
			if len(encoded) != 16+len(test.entry.Key)+len(test.entry.Value) {
				t.Fatalf("encoded length = %d, want %d", len(encoded), 16+len(test.entry.Key)+len(test.entry.Value))
			}
			wantKeyLength := uint32(len(test.entry.Key))
			if test.entry.Tombstone {
				wantKeyLength |= 1 << 31
			}
			if got := binary.BigEndian.Uint32(encoded[0:4]); got != wantKeyLength {
				t.Fatalf("key length = %d, want %d", got, len(test.entry.Key))
			}
			if got := binary.BigEndian.Uint32(encoded[4:8]); got != uint32(len(test.entry.Value)) {
				t.Fatalf("value length = %d, want %d", got, len(test.entry.Value))
			}
			if got := binary.BigEndian.Uint64(encoded[8:16]); got != test.entry.Seq {
				t.Fatalf("sequence = %d, want %d", got, test.entry.Seq)
			}
			if !bytes.Equal(encoded[16:16+len(test.entry.Key)], test.entry.Key) {
				t.Fatal("encoded key does not match")
			}
			if !bytes.Equal(encoded[16+len(test.entry.Key):], test.entry.Value) {
				t.Fatal("encoded value does not match")
			}
			decoded, size, err := DecodeRecord(encoded)
			if err != nil || size != len(encoded) || !bytes.Equal(decoded.Key, test.entry.Key) || !bytes.Equal(decoded.Value, test.entry.Value) || decoded.Seq != test.entry.Seq || decoded.Tombstone != test.entry.Tombstone {
				t.Fatalf("DecodeRecord() = %+v, size %d, error %v", decoded, size, err)
			}
		})
	}

	first := EncodeRecord(memtable.Entry{Key: []byte("a"), Value: []byte("1")})
	second := EncodeRecord(memtable.Entry{Key: []byte("b"), Value: []byte("22")})
	concatenated := append(first, second...)
	secondStart := 16 + len("a") + len("1")
	if !bytes.Equal(concatenated[secondStart:], second) {
		t.Fatal("concatenated records are not self-delimiting")
	}
}

func TestBuilderSplitsBlocks(t *testing.T) {
	entries := []memtable.Entry{
		{Key: []byte("a"), Value: bytes.Repeat([]byte{'a'}, 3000)},
		{Key: []byte("b"), Value: bytes.Repeat([]byte{'b'}, 3000)},
		{Key: []byte("c"), Value: bytes.Repeat([]byte{'c'}, 3000)},
	}
	table := memtable.New(16 * 1024 * 1024)
	for _, entry := range entries {
		if err := table.Put(entry.Key, entry.Value); err != nil {
			t.Fatalf("Put() error = %v", err)
		}
	}
	built, err := NewBuilder().Build(table)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	reader := mustReader(t, built.Data)
	if len(reader.index) != len(entries) {
		t.Fatalf("block count = %d, want %d", len(reader.index), len(entries))
	}
	for entryIndex, entry := range entries {
		block := reader.index[entryIndex]
		if !bytes.Equal(block.FirstKey, entry.Key) {
			t.Fatalf("block %d first key = %q, want %q", entryIndex, block.FirstKey, entry.Key)
		}
		if !bytes.Equal(built.Data[block.Offset:block.Offset+block.Size], EncodeRecord(entry)) {
			t.Fatalf("entry %d was not kept as one block", entryIndex)
		}
	}

	largeEntry := memtable.Entry{Key: []byte("large"), Value: bytes.Repeat([]byte{'x'}, MaxBlockSize+1)}
	largeTable := memtable.New(16 * 1024 * 1024)
	if err := largeTable.Put(largeEntry.Key, largeEntry.Value); err != nil {
		t.Fatalf("large Put() error = %v", err)
	}
	largeBuilt, err := NewBuilder().Build(largeTable)
	if err != nil {
		t.Fatalf("large Build() error = %v", err)
	}
	if count := len(mustReader(t, largeBuilt.Data).index); count != 1 {
		t.Fatalf("oversized entry block count = %d, want 1", count)
	}
}

func TestWriterRejectsMisuse(t *testing.T) {
	writer := NewWriter(io.Discard)
	if err := writer.Add(memtable.Entry{Key: []byte("b")}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"b", "a"} {
		if err := writer.Add(memtable.Entry{Key: []byte(key)}); !errors.Is(err, ErrKeyOrder) {
			t.Fatalf("Add(%q) after b error = %v, want %v", key, err, ErrKeyOrder)
		}
	}
	if err := writer.Add(memtable.Entry{Key: []byte("c"), Value: []byte("x"), Tombstone: true}); !errors.Is(err, ErrMalformedRecord) {
		t.Fatalf("tombstone with value error = %v, want %v", err, ErrMalformedRecord)
	}
	summary, err := writer.Finish()
	if err != nil || summary.Entries != 1 || summary.Blocks != 1 || string(summary.Smallest) != "b" || string(summary.Largest) != "b" {
		t.Fatalf("Finish() = %+v, %v", summary, err)
	}
	if err := writer.Add(memtable.Entry{Key: []byte("d")}); !errors.Is(err, ErrWriterFinished) {
		t.Fatalf("Add after Finish error = %v, want %v", err, ErrWriterFinished)
	}
}

func TestDecodeRecordRejectsMalformedInput(t *testing.T) {
	if _, _, err := DecodeRecord([]byte{1, 2, 3}); err != ErrMalformedRecord {
		t.Fatalf("DecodeRecord() error = %v, want %v", err, ErrMalformedRecord)
	}
	record := EncodeRecord(memtable.Entry{Key: []byte("key"), Value: []byte("value"), Seq: 3})
	if _, _, err := DecodeRecord(record[:len(record)-1]); err != ErrMalformedRecord {
		t.Fatalf("truncated DecodeRecord() error = %v, want %v", err, ErrMalformedRecord)
	}
}

func TestBuilderSSTableLayout(t *testing.T) {
	// Each record is just over half a block, so each gets its own block.
	entries := []memtable.Entry{
		{Key: []byte("a"), Value: bytes.Repeat([]byte{'a'}, MaxBlockSize/2+1), Seq: 1},
		{Key: []byte("b"), Value: bytes.Repeat([]byte{'b'}, MaxBlockSize/2+1), Seq: 2},
	}
	table := memtable.New(0)
	for _, entry := range entries {
		if err := table.PutEntry(entry); err != nil {
			t.Fatal(err)
		}
	}
	built, err := NewBuilder().Build(table)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	data := built.Data
	crc := func(data []byte) uint32 { return crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)) }

	// Blocks, each followed by its CRC-32C; build the expected index alongside.
	offset := 0
	var wantIndex []byte
	for blockIndex, entry := range entries {
		encoded := EncodeRecord(entry)
		if !bytes.Equal(data[offset:offset+len(encoded)], encoded) {
			t.Fatalf("block %d bytes do not match", blockIndex)
		}
		if trailer := binary.BigEndian.Uint32(data[offset+len(encoded):]); trailer != crc(encoded) {
			t.Fatalf("block %d CRC = %08x", blockIndex, trailer)
		}
		wantIndex = binary.BigEndian.AppendUint64(wantIndex, uint64(offset))
		wantIndex = binary.BigEndian.AppendUint64(wantIndex, uint64(len(encoded)))
		wantIndex = binary.BigEndian.AppendUint32(wantIndex, uint32(len(entry.Key)))
		wantIndex = append(wantIndex, entry.Key...)
		offset += len(encoded) + BlockTrailerSize
	}

	// Footer: index offset, index size, filter size, index CRC, filter
	// CRC, version, magic.
	footer := data[len(data)-FooterSize:]
	filterSize := binary.BigEndian.Uint64(footer[16:24])
	filterData := data[offset : offset+int(filterSize)]
	indexOffset := offset + int(filterSize)

	// Filter directly after the last block, then the index.
	keyFilter, err := filter.Decode(filterData)
	if err != nil {
		t.Fatalf("filter block does not decode: %v", err)
	}
	for _, entry := range entries {
		if !keyFilter.Contains(filter.KeyHash(entry.Key)) {
			t.Fatalf("filter does not contain %q", entry.Key)
		}
	}
	if !bytes.Equal(data[indexOffset:indexOffset+len(wantIndex)], wantIndex) {
		t.Fatal("index bytes do not match")
	}
	if len(data) != indexOffset+len(wantIndex)+FooterSize {
		t.Fatalf("table size = %d, want %d", len(data), indexOffset+len(wantIndex)+FooterSize)
	}
	if got := binary.BigEndian.Uint64(footer[0:8]); got != uint64(indexOffset) {
		t.Fatalf("footer index offset = %d, want %d", got, indexOffset)
	}
	if got := binary.BigEndian.Uint64(footer[8:16]); got != uint64(len(wantIndex)) {
		t.Fatalf("footer index size = %d, want %d", got, len(wantIndex))
	}
	if got := binary.BigEndian.Uint32(footer[24:28]); got != crc(wantIndex) {
		t.Fatalf("footer index CRC = %08x", got)
	}
	if got := binary.BigEndian.Uint32(footer[28:32]); got != crc(filterData) {
		t.Fatalf("footer filter CRC = %08x", got)
	}
	if got := binary.BigEndian.Uint32(footer[32:36]); got != FormatVersion {
		t.Fatalf("footer version = %d, want %d", got, FormatVersion)
	}
	if got := string(footer[36:44]); got != "LSMTABLE" {
		t.Fatalf("footer magic = %q, want LSMTABLE", got)
	}
}

func mustReader(t *testing.T, data []byte) *Reader {
	t.Helper()
	reader, err := NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("NewReader() error = %v", err)
	}
	return reader
}
