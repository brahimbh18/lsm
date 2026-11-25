package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sort"

	"lsm/internal/memtable"
)

var (
	ErrNotSSTable         = errors.New("not an SSTable: bad magic number")
	ErrUnsupportedVersion = errors.New("unsupported SSTable format version")
	ErrChecksumMismatch   = errors.New("SSTable checksum mismatch")
)

// Reader reads an SSTable through an io.ReaderAt. NewReader loads and
// verifies only the footer and index; Get then reads a single block.
type Reader struct {
	source io.ReaderAt
	index  []IndexEntry
}

// NewReader validates the footer (magic, version, bounds) and the index
// (checksum, block layout, first-key order) of a table of the given size.
func NewReader(source io.ReaderAt, size int64) (*Reader, error) {
	if size < FooterSize {
		return nil, ErrMalformedRecord
	}
	footerData := make([]byte, FooterSize)
	if err := readFull(source, footerData, size-FooterSize); err != nil {
		return nil, err
	}
	footer, err := decodeFooter(footerData)
	if err != nil {
		return nil, err
	}
	footerStart := uint64(size - FooterSize)
	if footer.IndexOffset > footerStart || footer.IndexSize != footerStart-footer.IndexOffset {
		return nil, ErrMalformedRecord
	}
	indexData := make([]byte, footer.IndexSize)
	if err := readFull(source, indexData, int64(footer.IndexOffset)); err != nil {
		return nil, err
	}
	if checksum(indexData) != footer.IndexChecksum {
		return nil, ErrChecksumMismatch
	}
	index, err := decodeIndex(indexData, footer.IndexOffset)
	if err != nil {
		return nil, err
	}
	return &Reader{source: source, index: index}, nil
}

// Get returns the entry stored for key, including tombstones. It binary
// searches the index for the only block that can hold key and reads just
// that block.
func (r *Reader) Get(key []byte) (memtable.Entry, bool, error) {
	// The candidate is the last block whose first key is <= key.
	blockIndex := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].FirstKey, key) > 0
	}) - 1
	if blockIndex < 0 {
		return memtable.Entry{}, false, nil
	}
	data, err := r.readBlock(blockIndex)
	if err != nil {
		return memtable.Entry{}, false, err
	}
	for offset := 0; offset < len(data); {
		entry, size, err := DecodeRecord(data[offset:])
		if err != nil {
			return memtable.Entry{}, false, err
		}
		switch comparison := bytes.Compare(entry.Key, key); {
		case comparison == 0:
			return entry, true, nil
		case comparison > 0:
			return memtable.Entry{}, false, nil
		}
		offset += size
	}
	return memtable.Entry{}, false, nil
}

// Entries reads, verifies, and decodes every block, returning all entries
// in key order.
func (r *Reader) Entries() ([]memtable.Entry, error) {
	entries := make([]memtable.Entry, 0)
	for blockIndex := range r.index {
		data, err := r.readBlock(blockIndex)
		if err != nil {
			return nil, err
		}
		records, err := decodeBlock(data, r.index[blockIndex].FirstKey)
		if err != nil {
			return nil, err
		}
		if len(entries) > 0 && bytes.Compare(records[0].Key, entries[len(entries)-1].Key) <= 0 {
			return nil, ErrMalformedRecord
		}
		entries = append(entries, records...)
	}
	return entries, nil
}

// KeyRange returns the smallest and largest keys. The smallest comes from
// the index; the largest needs only the last block.
func (r *Reader) KeyRange() (smallest, largest []byte, err error) {
	if len(r.index) == 0 {
		return nil, nil, nil
	}
	last := len(r.index) - 1
	data, err := r.readBlock(last)
	if err != nil {
		return nil, nil, err
	}
	records, err := decodeBlock(data, r.index[last].FirstKey)
	if err != nil {
		return nil, nil, err
	}
	return bytes.Clone(r.index[0].FirstKey), records[len(records)-1].Key, nil
}

// readBlock reads block i and verifies its CRC trailer.
func (r *Reader) readBlock(i int) ([]byte, error) {
	entry := r.index[i]
	data := make([]byte, entry.Size+BlockTrailerSize)
	if err := readFull(r.source, data, int64(entry.Offset)); err != nil {
		return nil, err
	}
	body := data[:entry.Size]
	if checksum(body) != binary.BigEndian.Uint32(data[entry.Size:]) {
		return nil, ErrChecksumMismatch
	}
	return body, nil
}

// DecodeSSTable validates and decodes every record in an in-memory SSTable.
// The returned entries retain the table's key order.
func DecodeSSTable(data []byte) ([]memtable.Entry, error) {
	reader, err := NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	return reader.Entries()
}

// MaxSequence returns the highest sequence number in an in-memory SSTable.
func MaxSequence(data []byte) (uint64, error) {
	entries, err := DecodeSSTable(data)
	if err != nil {
		return 0, err
	}
	var maximum uint64
	for _, entry := range entries {
		maximum = max(maximum, entry.Seq)
	}
	return maximum, nil
}

func decodeFooter(data []byte) (Footer, error) {
	if binary.BigEndian.Uint64(data[24:32]) != Magic {
		return Footer{}, ErrNotSSTable
	}
	footer := Footer{
		IndexOffset:   binary.BigEndian.Uint64(data[0:8]),
		IndexSize:     binary.BigEndian.Uint64(data[8:16]),
		IndexChecksum: binary.BigEndian.Uint32(data[16:20]),
		Version:       binary.BigEndian.Uint32(data[20:24]),
	}
	if footer.Version != FormatVersion {
		return Footer{}, ErrUnsupportedVersion
	}
	return footer, nil
}

// decodeIndex parses index entries and checks that blocks are contiguous,
// start at offset 0, end exactly at dataEnd, and have increasing first keys.
func decodeIndex(data []byte, dataEnd uint64) ([]IndexEntry, error) {
	entries := make([]IndexEntry, 0)
	var nextOffset uint64
	for position := 0; position < len(data); {
		if len(data)-position < indexEntryHeaderSize {
			return nil, ErrMalformedRecord
		}
		offset := binary.BigEndian.Uint64(data[position : position+8])
		size := binary.BigEndian.Uint64(data[position+8 : position+16])
		keyLength := uint64(binary.BigEndian.Uint32(data[position+16 : position+20]))
		position += indexEntryHeaderSize
		if keyLength > uint64(len(data)-position) {
			return nil, ErrMalformedRecord
		}
		firstKey := bytes.Clone(data[position : position+int(keyLength)])
		position += int(keyLength)

		if offset != nextOffset || size == 0 || size > dataEnd-offset || dataEnd-offset-size < BlockTrailerSize {
			return nil, ErrMalformedRecord
		}
		if len(entries) > 0 && bytes.Compare(firstKey, entries[len(entries)-1].FirstKey) <= 0 {
			return nil, ErrMalformedRecord
		}
		nextOffset = offset + size + BlockTrailerSize
		entries = append(entries, IndexEntry{Offset: offset, Size: size, FirstKey: firstKey})
	}
	if nextOffset != dataEnd {
		return nil, ErrMalformedRecord
	}
	return entries, nil
}

// decodeBlock decodes a verified block and checks that it is non-empty,
// starts with the index's first key, and is strictly sorted.
func decodeBlock(data []byte, firstKey []byte) ([]memtable.Entry, error) {
	records := make([]memtable.Entry, 0)
	for offset := 0; offset < len(data); {
		entry, size, err := DecodeRecord(data[offset:])
		if err != nil {
			return nil, err
		}
		if len(records) > 0 && bytes.Compare(entry.Key, records[len(records)-1].Key) <= 0 {
			return nil, ErrMalformedRecord
		}
		records = append(records, entry)
		offset += size
	}
	if len(records) == 0 || !bytes.Equal(records[0].Key, firstKey) {
		return nil, ErrMalformedRecord
	}
	return records, nil
}

// readFull reads len(buffer) bytes at offset; a short read means the file is
// truncated.
func readFull(source io.ReaderAt, buffer []byte, offset int64) error {
	n, err := source.ReadAt(buffer, offset)
	if n == len(buffer) {
		return nil
	}
	if err == nil || err == io.EOF {
		return ErrMalformedRecord
	}
	return err
}
