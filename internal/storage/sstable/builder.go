package sstable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"

	"lsm/internal/memtable"
)

var ErrRecordTooLarge = errors.New("record field exceeds uint32 length")
var ErrMalformedRecord = errors.New("malformed SSTable record")

const (
	tombstoneFlag    = uint32(1 << 31)
	recordHeaderSize = 16
	// indexEntryHeaderSize is offset (8) + size (8) + first-key length (4).
	indexEntryHeaderSize = 20
)

// crcTable uses the Castagnoli polynomial (CRC-32C), which modern CPUs
// compute with a dedicated instruction.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

func checksum(data []byte) uint32 {
	return crc32.Checksum(data, crcTable)
}

type Builder struct {
}

func NewBuilder() *Builder {
	return &Builder{}
}

// Build encodes the memtable's entries, which are sorted by key, as an
// SSTable: data blocks each followed by a CRC, the block index, and the
// footer.
func (b *Builder) Build(table *memtable.MemTable) (*SSTable, error) {
	entries := table.Entries()
	for _, entry := range entries {
		if uint64(len(entry.Key)) > uint64(tombstoneFlag-1) || uint64(len(entry.Value)) > uint64(^uint32(0)) {
			return nil, ErrRecordTooLarge
		}
		if entry.Tombstone && len(entry.Value) != 0 {
			return nil, ErrMalformedRecord
		}
	}

	blocks := SplitBlocks(entries)
	data := make([]byte, 0)
	index := Index{Entries: make([]IndexEntry, 0, len(blocks))}

	for _, block := range blocks {
		blockData := EncodeBlock(block)
		index.Entries = append(index.Entries, IndexEntry{
			Offset:   uint64(len(data)),
			Size:     uint64(len(blockData)),
			FirstKey: block.Records[0].Key,
		})
		data = append(data, blockData...)
		data = binary.BigEndian.AppendUint32(data, checksum(blockData))
	}

	indexOffset := uint64(len(data))
	encodedIndex := EncodeIndex(index)
	data = append(data, encodedIndex...)
	data = append(data, EncodeFooter(Footer{
		IndexOffset:   indexOffset,
		IndexSize:     uint64(len(encodedIndex)),
		IndexChecksum: checksum(encodedIndex),
		Version:       FormatVersion,
	})...)

	return &SSTable{Data: data}, nil
}

func SplitBlocks(entries []memtable.Entry) []Block {
	blocks := make([]Block, 0)
	current := Block{}
	currentSize := 0

	for _, entry := range entries {
		size := recordSize(entry)
		if len(current.Records) > 0 && currentSize+size > MaxBlockSize {
			blocks = append(blocks, current)
			current = Block{}
			currentSize = 0
		}
		current.Records = append(current.Records, entry)
		currentSize += size
	}

	if len(current.Records) > 0 {
		blocks = append(blocks, current)
	}
	return blocks
}

func recordSize(entry memtable.Entry) int {
	return recordHeaderSize + len(entry.Key) + len(entry.Value)
}

func EncodeRecord(entry memtable.Entry) []byte {
	data := make([]byte, recordSize(entry))
	keyLength := uint32(len(entry.Key))
	if entry.Tombstone {
		keyLength |= tombstoneFlag
	}
	binary.BigEndian.PutUint32(data[0:4], keyLength)
	binary.BigEndian.PutUint32(data[4:8], uint32(len(entry.Value)))
	binary.BigEndian.PutUint64(data[8:16], entry.Seq)
	copy(data[16:], entry.Key)
	copy(data[16+len(entry.Key):], entry.Value)
	return data
}

func DecodeRecord(data []byte) (memtable.Entry, int, error) {
	if len(data) < recordHeaderSize {
		return memtable.Entry{}, 0, ErrMalformedRecord
	}
	encodedKeyLen := binary.BigEndian.Uint32(data[0:4])
	tombstone := encodedKeyLen&tombstoneFlag != 0
	keyLen := uint64(encodedKeyLen &^ tombstoneFlag)
	valueLen := uint64(binary.BigEndian.Uint32(data[4:8]))
	if tombstone && valueLen != 0 {
		return memtable.Entry{}, 0, ErrMalformedRecord
	}
	recordLen := uint64(recordHeaderSize) + keyLen + valueLen
	if recordLen > uint64(len(data)) {
		return memtable.Entry{}, 0, ErrMalformedRecord
	}
	keyEnd := recordHeaderSize + int(keyLen)
	value := append([]byte(nil), data[keyEnd:int(recordLen)]...)
	if tombstone {
		value = nil
	}
	return memtable.Entry{
		Key:       append([]byte(nil), data[recordHeaderSize:keyEnd]...),
		Value:     value,
		Seq:       binary.BigEndian.Uint64(data[8:16]),
		Tombstone: tombstone,
	}, int(recordLen), nil
}

// EncodeBlock concatenates a block's records. The CRC trailer is appended by
// Build, not included here.
func EncodeBlock(block Block) []byte {
	var data []byte
	for _, entry := range block.Records {
		data = append(data, EncodeRecord(entry)...)
	}
	return data
}

// EncodeIndex writes one entry per block: offset (uint64), size (uint64),
// first-key length (uint32), first key.
func EncodeIndex(index Index) []byte {
	var data []byte
	for _, entry := range index.Entries {
		data = binary.BigEndian.AppendUint64(data, entry.Offset)
		data = binary.BigEndian.AppendUint64(data, entry.Size)
		data = binary.BigEndian.AppendUint32(data, uint32(len(entry.FirstKey)))
		data = append(data, entry.FirstKey...)
	}
	return data
}

// EncodeFooter writes the fixed-size footer: index offset (uint64), index
// size (uint64), index CRC (uint32), format version (uint32), magic (uint64).
func EncodeFooter(footer Footer) []byte {
	data := make([]byte, FooterSize)
	binary.BigEndian.PutUint64(data[0:8], footer.IndexOffset)
	binary.BigEndian.PutUint64(data[8:16], footer.IndexSize)
	binary.BigEndian.PutUint32(data[16:20], footer.IndexChecksum)
	binary.BigEndian.PutUint32(data[20:24], footer.Version)
	binary.BigEndian.PutUint64(data[24:32], Magic)
	return data
}
