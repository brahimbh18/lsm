package storage

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"lsm/internal/storage/sstable"
)

type Storage struct {
	directory string
	nextID    uint64
	mu        sync.Mutex
}

type WriteResult struct {
	ID        uint64
	Path      string
	Size      int64
	WriteTime time.Duration
	SyncTime  time.Duration
	CloseTime time.Duration
}

func NewStorage(directory string) (*Storage, error) {
	if err := os.MkdirAll(directory, 0755); err != nil {
		return nil, err
	}

	nextID, err := nextTableID(directory)
	if err != nil {
		return nil, err
	}

	return &Storage{directory: directory, nextID: nextID}, nil
}

// writeBufferSize batches block writes into large file writes.
const writeBufferSize = 256 * 1024

func (s *Storage) Write(table *sstable.SSTable) error {
	_, err := s.WriteWithInfo(table)
	return err
}

// WriteWithInfo writes an SSTable that is already encoded in memory.
func (s *Storage) WriteWithInfo(table *sstable.SSTable) (WriteResult, error) {
	return s.writeFile(func(out io.Writer) (uint64, error) {
		n, err := out.Write(table.Data)
		if err == nil && n != len(table.Data) {
			err = io.ErrShortWrite
		}
		return uint64(n), err
	})
}

// WriteTable creates a new SSTable by streaming entries into it: fill adds
// entries to the writer in key order. Only one block and the index are held
// in memory, whatever the table size.
func (s *Storage) WriteTable(fill func(*sstable.Writer) error) (WriteResult, sstable.Summary, error) {
	var summary sstable.Summary
	result, err := s.writeFile(func(out io.Writer) (uint64, error) {
		writer := sstable.NewWriter(out)
		if err := fill(writer); err != nil {
			return 0, err
		}
		var err error
		summary, err = writer.Finish()
		return summary.Size, err
	})
	if err != nil {
		return WriteResult{}, sstable.Summary{}, err
	}
	return result, summary, nil
}

// writeFile allocates an ID, creates its file, writes it through a buffer,
// syncs, and closes it. The ID is taken before writing, so concurrent writers
// (flush and compaction) do not wait for each other. On any error the partial
// file is removed; its ID is not reused.
func (s *Storage) writeFile(write func(io.Writer) (uint64, error)) (WriteResult, error) {
	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.mu.Unlock()

	path := s.tablePath(id)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return WriteResult{}, err
	}
	fail := func(err error) (WriteResult, error) {
		_ = file.Close()
		_ = os.Remove(path)
		return WriteResult{}, err
	}

	writeStart := time.Now()
	buffered := bufio.NewWriterSize(file, writeBufferSize)
	size, err := write(buffered)
	if err != nil {
		return fail(err)
	}
	if err := buffered.Flush(); err != nil {
		return fail(err)
	}
	writeTime := time.Since(writeStart)
	syncStart := time.Now()
	if err := file.Sync(); err != nil {
		return fail(err)
	}
	syncTime := time.Since(syncStart)
	closeStart := time.Now()
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return WriteResult{}, err
	}
	closeTime := time.Since(closeStart)

	return WriteResult{
		ID: id, Path: path, Size: int64(size),
		WriteTime: writeTime, SyncTime: syncTime, CloseTime: closeTime,
	}, nil
}

// Read loads a whole SSTable into memory, for compaction and recovery.
func (s *Storage) Read(id uint64) (*sstable.SSTable, error) {
	data, err := os.ReadFile(s.tablePath(id))
	if err != nil {
		return nil, err
	}
	return &sstable.SSTable{Data: data}, nil
}

// Table is an open SSTable file for point lookups. Only its footer and index
// are in memory; Get reads one block from the file. Close releases the file.
type Table struct {
	*sstable.Reader
	file *os.File
}

func (t *Table) Close() error {
	return t.file.Close()
}

// OpenTable opens an SSTable and verifies its footer and index.
func (s *Storage) OpenTable(id uint64) (*Table, error) {
	file, err := os.Open(s.tablePath(id))
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	reader, err := sstable.NewReader(file, info.Size())
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &Table{Reader: reader, file: file}, nil
}

func (s *Storage) Delete(id uint64) error {
	return os.Remove(s.tablePath(id))
}

func (s *Storage) tablePath(id uint64) string {
	return filepath.Join(s.directory, fmt.Sprintf("%06d.sst", id))
}

func nextTableID(directory string) (uint64, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return 0, err
	}

	var nextID uint64 = 1
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".sst" {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimSuffix(entry.Name(), ".sst"), 10, 64)
		if err != nil {
			continue
		}
		if id >= nextID {
			nextID = id + 1
		}
	}
	return nextID, nil
}
