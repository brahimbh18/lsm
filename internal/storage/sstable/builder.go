package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"

	"lsm/internal/memtable"
	"lsm/internal/storage/filter"
)

var (
	ErrRecordTooLarge  = errors.New("record field exceeds uint32 length")
	ErrMalformedRecord = errors.New("malformed SSTable record")
	ErrKeyOrder        = errors.New("SSTable keys must be added in strictly increasing order")
	ErrWriterFinished  = errors.New("SSTable writer already finished")
)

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

// Summary describes a finished table.
type Summary struct {
	Size        uint64
	Entries     int
	Blocks      int
	Smallest    []byte
	Largest     []byte
	MaxSequence uint64
}

// Writer streams an SSTable to an io.Writer. Entries must be added in
// strictly increasing key order. Records are encoded directly into a single
// reusable block buffer; each full block is written out with its CRC, so
// memory use is one block plus the index, whatever the table size. Wrap a
// file in a bufio.Writer to batch the block writes.
type Writer struct {
	out      io.Writer
	offset   uint64
	block    []byte
	firstKey []byte
	lastKey  []byte
	index    []byte
	hashes   []uint64 // key hashes for the filter, 8 bytes per key
	summary  Summary
	finished bool
}

func NewWriter(out io.Writer) *Writer {
	return &Writer{out: out, block: make([]byte, 0, MaxBlockSize+BlockTrailerSize)}
}

// Add appends one entry. The entry's slices are copied; the caller may reuse
// them afterwards.
func (w *Writer) Add(entry memtable.Entry) error {
	if w.finished {
		return ErrWriterFinished
	}
	if uint64(len(entry.Key)) > uint64(tombstoneFlag-1) || uint64(len(entry.Value)) > uint64(^uint32(0)) {
		return ErrRecordTooLarge
	}
	if entry.Tombstone && len(entry.Value) != 0 {
		return ErrMalformedRecord
	}
	if w.summary.Entries > 0 && bytes.Compare(entry.Key, w.lastKey) <= 0 {
		return ErrKeyOrder
	}
	if len(w.block) > 0 && len(w.block)+recordSize(entry) > MaxBlockSize {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	if len(w.block) == 0 {
		w.firstKey = append(w.firstKey[:0], entry.Key...)
	}
	w.block = appendRecord(w.block, entry)
	w.lastKey = append(w.lastKey[:0], entry.Key...)
	w.hashes = append(w.hashes, filter.KeyHash(entry.Key))
	if w.summary.Entries == 0 {
		w.summary.Smallest = bytes.Clone(entry.Key)
	}
	w.summary.Entries++
	w.summary.MaxSequence = max(w.summary.MaxSequence, entry.Seq)
	return nil
}

// Size returns about how large the table would be if finished now: bytes
// written so far plus the pending block and index.
func (w *Writer) Size() uint64 {
	return w.offset + uint64(len(w.block)+len(w.index))
}

// Finish writes the last block, the index, and the footer.
func (w *Writer) Finish() (Summary, error) {
	if w.finished {
		return Summary{}, ErrWriterFinished
	}
	w.finished = true
	if len(w.block) > 0 {
		if err := w.flushBlock(); err != nil {
			return Summary{}, err
		}
	}
	filterData := filter.Build(w.hashes).AppendTo(nil)
	w.hashes = nil
	if err := w.write(filterData); err != nil {
		return Summary{}, err
	}
	indexOffset := w.offset
	if err := w.write(w.index); err != nil {
		return Summary{}, err
	}
	footer := EncodeFooter(Footer{
		IndexOffset:    indexOffset,
		IndexSize:      uint64(len(w.index)),
		FilterSize:     uint64(len(filterData)),
		IndexChecksum:  checksum(w.index),
		FilterChecksum: checksum(filterData),
		Version:        FormatVersion,
	})
	if err := w.write(footer); err != nil {
		return Summary{}, err
	}
	if w.summary.Entries > 0 {
		w.summary.Largest = bytes.Clone(w.lastKey)
	}
	w.summary.Size = w.offset
	return w.summary, nil
}

// flushBlock records the block in the index, appends its CRC, and writes it.
func (w *Writer) flushBlock() error {
	w.index = binary.BigEndian.AppendUint64(w.index, w.offset)
	w.index = binary.BigEndian.AppendUint64(w.index, uint64(len(w.block)))
	w.index = binary.BigEndian.AppendUint32(w.index, uint32(len(w.firstKey)))
	w.index = append(w.index, w.firstKey...)
	w.block = binary.BigEndian.AppendUint32(w.block, checksum(w.block))
	if err := w.write(w.block); err != nil {
		return err
	}
	w.summary.Blocks++
	if cap(w.block) > 2*(MaxBlockSize+BlockTrailerSize) {
		// Do not keep a buffer grown by one oversized record.
		w.block = make([]byte, 0, MaxBlockSize+BlockTrailerSize)
	} else {
		w.block = w.block[:0]
	}
	return nil
}

func (w *Writer) write(data []byte) error {
	n, err := w.out.Write(data)
	w.offset += uint64(n)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return err
}

// EstimateSize returns roughly the encoded size of a table holding entries
// records whose keys and values total dataBytes, for presizing buffers.
func EstimateSize(entries, dataBytes int) int {
	records := dataBytes + entries*recordHeaderSize
	blocks := records/MaxBlockSize + 1
	return records + blocks*(BlockTrailerSize+indexEntryHeaderSize+32) + FooterSize
}

type Builder struct {
}

func NewBuilder() *Builder {
	return &Builder{}
}

// Build encodes a memtable as an in-memory SSTable, streaming its entries
// in place into one presized buffer.
func (b *Builder) Build(table *memtable.MemTable) (*SSTable, error) {
	var buffer bytes.Buffer
	buffer.Grow(EstimateSize(table.Len(), table.Size()))
	writer := NewWriter(&buffer)
	for entry := range table.All() {
		if err := writer.Add(entry); err != nil {
			return nil, err
		}
	}
	if _, err := writer.Finish(); err != nil {
		return nil, err
	}
	return &SSTable{Data: buffer.Bytes()}, nil
}

func recordSize(entry memtable.Entry) int {
	return recordHeaderSize + len(entry.Key) + len(entry.Value)
}

// appendRecord appends the encoded record (header, key, value) to data.
func appendRecord(data []byte, entry memtable.Entry) []byte {
	keyLength := uint32(len(entry.Key))
	if entry.Tombstone {
		keyLength |= tombstoneFlag
	}
	data = binary.BigEndian.AppendUint32(data, keyLength)
	data = binary.BigEndian.AppendUint32(data, uint32(len(entry.Value)))
	data = binary.BigEndian.AppendUint64(data, entry.Seq)
	data = append(data, entry.Key...)
	return append(data, entry.Value...)
}

func EncodeRecord(entry memtable.Entry) []byte {
	return appendRecord(make([]byte, 0, recordSize(entry)), entry)
}

// DecodeRecord decodes one record, copying its key and value.
func DecodeRecord(data []byte) (memtable.Entry, int, error) {
	entry, size, err := decodeRecordView(data)
	if err != nil {
		return memtable.Entry{}, 0, err
	}
	entry.Key = bytes.Clone(entry.Key)
	if entry.Key == nil {
		entry.Key = []byte{}
	}
	if !entry.Tombstone {
		entry.Value = append([]byte{}, entry.Value...)
	}
	return entry, size, nil
}

// decodeRecordView decodes one record without copying: the returned key and
// value alias data.
func decodeRecordView(data []byte) (memtable.Entry, int, error) {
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
	entry := memtable.Entry{
		Key:       data[recordHeaderSize:keyEnd:keyEnd],
		Seq:       binary.BigEndian.Uint64(data[8:16]),
		Tombstone: tombstone,
	}
	if !tombstone {
		entry.Value = data[keyEnd:recordLen:recordLen]
	}
	return entry, int(recordLen), nil
}

// EncodeFooter writes the fixed-size footer: index offset (uint64), index
// size (uint64), filter size (uint64), index CRC (uint32), filter CRC
// (uint32), format version (uint32), magic (uint64).
func EncodeFooter(footer Footer) []byte {
	data := make([]byte, FooterSize)
	binary.BigEndian.PutUint64(data[0:8], footer.IndexOffset)
	binary.BigEndian.PutUint64(data[8:16], footer.IndexSize)
	binary.BigEndian.PutUint64(data[16:24], footer.FilterSize)
	binary.BigEndian.PutUint32(data[24:28], footer.IndexChecksum)
	binary.BigEndian.PutUint32(data[28:32], footer.FilterChecksum)
	binary.BigEndian.PutUint32(data[32:36], footer.Version)
	binary.BigEndian.PutUint64(data[36:44], Magic)
	return data
}
