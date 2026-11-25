// Package sstable encodes and decodes immutable sorted string tables.
//
// File layout (format version 1, all integers big-endian):
//
//	[block 0][crc][block 1][crc]...[block N][crc][index][footer]
//
// A block is a run of records sorted by key, followed by a CRC-32C of the
// block's bytes. The index holds one entry per block: offset, size, and the
// block's first key. The fixed-size footer locates the index, checksums it,
// and ends with a version and a magic number that identify the file.
package sstable

import "lsm/internal/memtable"

const (
	// MaxBlockSize is the target size of a data block. A single record larger
	// than this gets a block of its own.
	MaxBlockSize = 4 * 1024
	// BlockTrailerSize is the CRC-32C stored after each block.
	BlockTrailerSize = 4
	// FooterSize is the fixed size of the footer at the end of the file.
	FooterSize = 32
	// FormatVersion is the version written to new tables.
	FormatVersion uint32 = 1
	// Magic ends every SSTable; its bytes spell "LSMTABLE".
	Magic uint64 = 0x4c534d5441424c45
)

type Block struct {
	Records []memtable.Entry
}

// IndexEntry locates one block. Size excludes the block's CRC trailer.
type IndexEntry struct {
	Offset   uint64
	Size     uint64
	FirstKey []byte
}

type Index struct {
	Entries []IndexEntry
}

type Footer struct {
	IndexOffset   uint64
	IndexSize     uint64
	IndexChecksum uint32
	Version       uint32
}

type SSTable struct {
	Data []byte
}
