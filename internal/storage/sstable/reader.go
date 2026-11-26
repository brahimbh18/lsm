package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sort"

	"lsm/internal/memtable"
	"lsm/internal/storage/filter"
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
	filter *filter.Filter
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
	if footer.IndexOffset > footerStart || footer.IndexSize != footerStart-footer.IndexOffset ||
		footer.FilterSize > footer.IndexOffset {
		return nil, ErrMalformedRecord
	}
	filterOffset := footer.IndexOffset - footer.FilterSize
	// Read the filter and the index into separate buffers: the filter keeps
	// referencing its buffer, while the raw index can be freed once parsed.
	filterData := make([]byte, footer.FilterSize)
	if err := readFull(source, filterData, int64(filterOffset)); err != nil {
		return nil, err
	}
	indexData := make([]byte, footer.IndexSize)
	if err := readFull(source, indexData, int64(footer.IndexOffset)); err != nil {
		return nil, err
	}
	if checksum(indexData) != footer.IndexChecksum || checksum(filterData) != footer.FilterChecksum {
		return nil, ErrChecksumMismatch
	}
	keyFilter, err := filter.Decode(filterData)
	if err != nil {
		return nil, ErrMalformedRecord
	}
	index, err := decodeIndex(indexData, filterOffset)
	if err != nil {
		return nil, err
	}
	return &Reader{source: source, index: index, filter: keyFilter}, nil
}

// MayContain reports whether key may be in the table, using only the filter
// (no I/O). False means the key is definitely absent.
func (r *Reader) MayContain(key []byte) bool {
	return r.filter.Contains(filter.KeyHash(key))
}

// Get returns the entry stored for key, including tombstones. It binary
// searches the index for the only block that can hold key and reads just
// that block. Only the matching record is copied.
func (r *Reader) Get(key []byte) (memtable.Entry, bool, error) {
	// The filter rules out most absent keys without reading any block.
	if !r.MayContain(key) {
		return memtable.Entry{}, false, nil
	}
	// The candidate is the last block whose first key is <= key.
	blockIndex := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].FirstKey, key) > 0
	}) - 1
	if blockIndex < 0 {
		return memtable.Entry{}, false, nil
	}
	data, err := r.readBlock(blockIndex, nil)
	if err != nil {
		return memtable.Entry{}, false, err
	}
	for offset := 0; offset < len(data); {
		entry, size, err := decodeRecordView(data[offset:])
		if err != nil {
			return memtable.Entry{}, false, err
		}
		switch comparison := bytes.Compare(entry.Key, key); {
		case comparison == 0:
			entry, _, err := DecodeRecord(data[offset:])
			return entry, err == nil, err
		case comparison > 0:
			return memtable.Entry{}, false, nil
		}
		offset += size
	}
	return memtable.Entry{}, false, nil
}

// Iterator walks a table's entries in key order, reading and verifying one
// block at a time into a reused buffer. The entry returned by Entry aliases
// that buffer and is valid only until the next call to Next.
type Iterator struct {
	reader    *Reader
	nextBlock int
	buffer    []byte
	block     []byte
	offset    int
	entry     memtable.Entry
	lastKey   []byte
	started   bool
	seek      []byte // skip entries before this key (set by IterFrom)
	err       error
}

// Iter returns an iterator positioned before the first entry.
func (r *Reader) Iter() *Iterator {
	return &Iterator{reader: r}
}

// IterFrom returns an iterator positioned before the first entry whose key
// is >= start. It uses the index to start at the only block that can hold
// start, instead of reading the table from the beginning.
func (r *Reader) IterFrom(start []byte) *Iterator {
	block := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].FirstKey, start) > 0
	}) - 1
	return &Iterator{reader: r, nextBlock: max(block, 0), seek: bytes.Clone(start)}
}

// Next advances to the next entry. It returns false at the end of the table
// or on error; check Err afterwards.
func (it *Iterator) Next() bool {
	for it.next() {
		if it.seek == nil || bytes.Compare(it.entry.Key, it.seek) >= 0 {
			it.seek = nil
			return true
		}
	}
	return false
}

func (it *Iterator) next() bool {
	if it.err != nil {
		return false
	}
	newBlock := false
	for it.offset >= len(it.block) {
		if it.nextBlock >= len(it.reader.index) {
			return false
		}
		block, err := it.reader.readBlock(it.nextBlock, it.buffer)
		if err != nil {
			it.err = err
			return false
		}
		it.buffer = block[:cap(block)]
		it.block, it.offset, newBlock = block, 0, true
		it.nextBlock++
	}
	entry, size, err := decodeRecordView(it.block[it.offset:])
	if err != nil {
		it.err = err
		return false
	}
	if newBlock && !bytes.Equal(entry.Key, it.reader.index[it.nextBlock-1].FirstKey) {
		it.err = ErrMalformedRecord
		return false
	}
	if it.started && bytes.Compare(entry.Key, it.lastKey) <= 0 {
		it.err = ErrMalformedRecord
		return false
	}
	it.lastKey = append(it.lastKey[:0], entry.Key...)
	it.started = true
	it.entry = entry
	it.offset += size
	return true
}

// Entry returns the current entry. Its slices alias the iterator's buffer.
func (it *Iterator) Entry() memtable.Entry {
	return it.entry
}

// Err returns the first error the iterator hit.
func (it *Iterator) Err() error {
	return it.err
}

// Entries reads, verifies, and decodes every block, returning copies of all
// entries in key order.
func (r *Reader) Entries() ([]memtable.Entry, error) {
	entries := make([]memtable.Entry, 0)
	iterator := r.Iter()
	for iterator.Next() {
		entry := iterator.Entry()
		entry.Key = bytes.Clone(entry.Key)
		if !entry.Tombstone {
			entry.Value = append([]byte{}, entry.Value...)
		}
		entries = append(entries, entry)
	}
	return entries, iterator.Err()
}

// KeyRange returns the smallest and largest keys. The smallest comes from
// the index; the largest needs only the last block.
func (r *Reader) KeyRange() (smallest, largest []byte, err error) {
	if len(r.index) == 0 {
		return nil, nil, nil
	}
	iterator := &Iterator{reader: r, nextBlock: len(r.index) - 1}
	for iterator.Next() {
		largest = append(largest[:0], iterator.Entry().Key...)
	}
	if err := iterator.Err(); err != nil {
		return nil, nil, err
	}
	return bytes.Clone(r.index[0].FirstKey), largest, nil
}

// readBlock reads block i into buffer (reallocated if too small), verifies
// its CRC trailer, and returns the block body.
func (r *Reader) readBlock(i int, buffer []byte) ([]byte, error) {
	entry := r.index[i]
	need := entry.Size + BlockTrailerSize
	if uint64(cap(buffer)) < need {
		buffer = make([]byte, need)
	}
	data := buffer[:need]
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
	if binary.BigEndian.Uint64(data[36:44]) != Magic {
		return Footer{}, ErrNotSSTable
	}
	footer := Footer{
		IndexOffset:    binary.BigEndian.Uint64(data[0:8]),
		IndexSize:      binary.BigEndian.Uint64(data[8:16]),
		FilterSize:     binary.BigEndian.Uint64(data[16:24]),
		IndexChecksum:  binary.BigEndian.Uint32(data[24:28]),
		FilterChecksum: binary.BigEndian.Uint32(data[28:32]),
		Version:        binary.BigEndian.Uint32(data[32:36]),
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
