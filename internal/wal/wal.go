package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"lsm/internal/memtable"
)

var (
	ErrCorruptRecord = errors.New("corrupt WAL record")
	ErrKeyTooLarge   = errors.New("key exceeds the WAL key length limit")
)

type WAL struct {
	mu   sync.Mutex
	file *os.File
	path string
}

func Open(path string) (*WAL, error) {
	file, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0644,
	)

	if err != nil {
		return nil, err
	}

	return &WAL{file: file, path: path}, nil
}

func (w *WAL) Path() string {
	return w.path
}

func (w *WAL) Append(key, value []byte, sequences ...uint64) error {
	entry := memtable.Entry{Key: key, Value: value}
	if len(sequences) > 1 {
		return ErrInvalidSequence
	}
	if len(sequences) == 1 {
		entry.Seq = sequences[0]
	}
	return w.AppendEntry(entry)
}

func (w *WAL) AppendEntry(entry memtable.Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if entry.Tombstone && len(entry.Value) != 0 {
		return ErrCorruptRecord
	}
	if len(entry.Key) > MaxKeyLength {
		return ErrKeyTooLarge
	}
	record := encode(entry)

	n, err := w.file.Write(record)
	if err != nil {
		return err
	}

	if n != len(record) {
		return io.ErrShortWrite
	}

	return nil
}

// AppendBatches encodes every batch and appends them all with a single
// write. Each batch is atomic: all records but its last carry the batch
// flag, so replay applies a batch only if all of its records are present.
// A single write is a batch of one.
func (w *WAL) AppendBatches(batches [][]memtable.Entry) error {
	size := 0
	for _, batch := range batches {
		for _, entry := range batch {
			if entry.Tombstone && len(entry.Value) != 0 {
				return ErrCorruptRecord
			}
			if len(entry.Key) > MaxKeyLength {
				return ErrKeyTooLarge
			}
			size += headerSize + len(entry.Key) + len(entry.Value) + checksumSize
		}
	}
	records := make([]byte, 0, size)
	for _, batch := range batches {
		for index, entry := range batch {
			records = appendRecord(records, entry, index < len(batch)-1)
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.file.Write(records)
	if err != nil {
		return err
	}
	if n != len(records) {
		return io.ErrShortWrite
	}
	return nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.file.Sync()
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.file.Close()
}

// Replay calls fn for every record of every complete batch, in order. A
// batch is applied only once its last record has been read, so a batch cut
// short by a crash is never partly applied. An incomplete tail (a torn
// record, or the records of an unfinished batch) is cut off with Truncate and
// the truncation is synced, so later appends start directly after the last
// complete batch instead of after the torn bytes.
func (w *WAL) Replay(fn func(memtable.Entry) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	// validEnd is the byte offset just past the last complete batch; offset
	// is just past the last complete record; pending holds the records of a
	// batch whose last record has not been read yet.
	var validEnd, offset int64
	var pending []memtable.Entry
	torn := false
	for {
		header := make([]byte, headerSize)

		_, err := io.ReadFull(w.file, header)

		if err == io.EOF {
			break
		}

		if err == io.ErrUnexpectedEOF {
			torn = true // incomplete final record header
			break
		}

		if err != nil {
			return err
		}

		encodedKeyLen := binary.BigEndian.Uint32(header[:4])
		tombstone := encodedKeyLen&tombstoneFlag != 0
		more := encodedKeyLen&moreFlag != 0
		keyLen := encodedKeyLen &^ (tombstoneFlag | moreFlag)
		valueLen := binary.BigEndian.Uint32(header[4:8])
		seq := binary.BigEndian.Uint64(header[8:16])
		if tombstone && valueLen != 0 {
			return ErrCorruptRecord
		}

		// Prevent unreasonable allocations from corrupt lengths.
		if uint64(keyLen)+uint64(valueLen) > 64*1024*1024 {
			return ErrCorruptRecord
		}

		payload := make([]byte, int(keyLen)+int(valueLen)+4)

		if _, err := io.ReadFull(w.file, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				torn = true // incomplete final record payload
				break
			}
			return err
		}

		record := append(header, payload...)

		expected := binary.BigEndian.Uint32(
			record[len(record)-4:],
		)

		actual := crc32.ChecksumIEEE(record[:len(record)-4])

		if expected != actual {
			return ErrCorruptRecord
		}

		key := payload[:keyLen]
		value := payload[keyLen : keyLen+valueLen]
		if tombstone {
			value = nil
		}

		offset += int64(len(record))
		pending = append(pending, memtable.Entry{Key: key, Value: value, Seq: seq, Tombstone: tombstone})
		if more {
			continue
		}
		for _, entry := range pending {
			if err := fn(entry); err != nil {
				return err
			}
		}
		pending = pending[:0]
		validEnd = offset
	}
	if len(pending) > 0 {
		torn = true // the log ends inside a batch: drop the whole batch
	}

	if torn {
		if err := w.file.Truncate(validEnd); err != nil {
			return err
		}
		if err := w.file.Sync(); err != nil {
			return err
		}
	}

	_, err := w.file.Seek(0, io.SeekEnd)
	return err
}
