// Package sstable encodes and decodes immutable sorted string tables.
//
// File layout (format version 1, all integers big-endian):
//
//	[block 0][crc]...[block N][crc][filter][index][footer]
//
// A block is a run of records sorted by key, followed by a CRC-32C of the
// block's bytes. The filter is a binary fuse filter over the table's keys,
// which lets a lookup skip the table without reading a block when the key is
// absent. The index holds one entry per block: offset, size, and the block's
// first key. The fixed-size footer locates and checksums the filter and the
// index, and ends with a version and a magic number that identify the file.
package sstable

const (
	// MaxBlockSize is the target size of a data block. A single record larger
	// than this gets a block of its own.
	MaxBlockSize = 4 * 1024
	// BlockTrailerSize is the CRC-32C stored after each block.
	BlockTrailerSize = 4
	// FooterSize is the fixed size of the footer at the end of the file.
	FooterSize = 44
	// FormatVersion is the version written and read. Version 2 added the
	// filter block; version 1 tables are not supported.
	FormatVersion uint32 = 2
	// Magic ends every SSTable; its bytes spell "LSMTABLE".
	Magic uint64 = 0x4c534d5441424c45
)

// IndexEntry locates one block. Size excludes the block's CRC trailer.
type IndexEntry struct {
	Offset   uint64
	Size     uint64
	FirstKey []byte
}

// Footer is the fixed-size trailer. The filter sits directly before the
// index, so its offset is IndexOffset - FilterSize.
type Footer struct {
	IndexOffset    uint64
	IndexSize      uint64
	FilterSize     uint64
	IndexChecksum  uint32
	FilterChecksum uint32
	Version        uint32
}

type SSTable struct {
	Data []byte
}
