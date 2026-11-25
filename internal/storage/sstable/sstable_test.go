package sstable

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"lsm/internal/memtable"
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
	if blocks := SplitBlocks(largeTable.Entries()); len(blocks) != 1 || len(blocks[0].Records) != 1 {
		t.Fatal("oversized entry was split")
	}
	largeBuilt, err := NewBuilder().Build(largeTable)
	if err != nil {
		t.Fatalf("large Build() error = %v", err)
	}
	if count := len(mustReader(t, largeBuilt.Data).index); count != 1 {
		t.Fatalf("oversized entry block count = %d, want 1", count)
	}
}

func TestEncodeBlock(t *testing.T) {
	block := Block{Records: []memtable.Entry{
		{Key: []byte("a"), Value: []byte("one")},
		{Key: []byte("b"), Value: []byte("two")},
	}}
	want := append(EncodeRecord(block.Records[0]), EncodeRecord(block.Records[1])...)
	if got := EncodeBlock(block); !bytes.Equal(got, want) {
		t.Fatalf("encoded block = %x, want %x", got, want)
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
	table := memtable.New(16 * 1024 * 1024)
	_ = table.Put([]byte("a"), bytes.Repeat([]byte{'a'}, MaxBlockSize))
	_ = table.Put([]byte("b"), bytes.Repeat([]byte{'b'}, MaxBlockSize))
	blocks := SplitBlocks(table.Entries())
	built, err := NewBuilder().Build(table)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	data := built.Data

	// Blocks, each followed by its CRC-32C.
	offset := 0
	wantIndex := Index{}
	for blockIndex, block := range blocks {
		encoded := EncodeBlock(block)
		if !bytes.Equal(data[offset:offset+len(encoded)], encoded) {
			t.Fatalf("block %d bytes do not match", blockIndex)
		}
		trailer := binary.BigEndian.Uint32(data[offset+len(encoded):])
		if trailer != crc32.Checksum(encoded, crc32.MakeTable(crc32.Castagnoli)) {
			t.Fatalf("block %d CRC = %08x", blockIndex, trailer)
		}
		wantIndex.Entries = append(wantIndex.Entries, IndexEntry{
			Offset: uint64(offset), Size: uint64(len(encoded)), FirstKey: block.Records[0].Key,
		})
		offset += len(encoded) + BlockTrailerSize
	}

	// Index directly after the last block.
	encodedIndex := EncodeIndex(wantIndex)
	if !bytes.Equal(data[offset:offset+len(encodedIndex)], encodedIndex) {
		t.Fatal("index bytes do not match")
	}

	// Footer: index offset, index size, index CRC, version, magic.
	footer := data[len(data)-FooterSize:]
	if len(data) != offset+len(encodedIndex)+FooterSize {
		t.Fatalf("table size = %d, want %d", len(data), offset+len(encodedIndex)+FooterSize)
	}
	if got := binary.BigEndian.Uint64(footer[0:8]); got != uint64(offset) {
		t.Fatalf("footer index offset = %d, want %d", got, offset)
	}
	if got := binary.BigEndian.Uint64(footer[8:16]); got != uint64(len(encodedIndex)) {
		t.Fatalf("footer index size = %d, want %d", got, len(encodedIndex))
	}
	if got := binary.BigEndian.Uint32(footer[16:20]); got != crc32.Checksum(encodedIndex, crc32.MakeTable(crc32.Castagnoli)) {
		t.Fatalf("footer index CRC = %08x", got)
	}
	if got := binary.BigEndian.Uint32(footer[20:24]); got != FormatVersion {
		t.Fatalf("footer version = %d, want %d", got, FormatVersion)
	}
	if got := string(footer[24:32]); got != "LSMTABLE" {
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
