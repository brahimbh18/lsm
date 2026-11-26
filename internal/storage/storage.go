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
	table, err := s.CreateTable()
	if err != nil {
		return WriteResult{}, sstable.Summary{}, err
	}
	if err := fill(table.Writer); err != nil {
		table.Abort()
		return WriteResult{}, sstable.Summary{}, err
	}
	return table.Finish()
}

// PendingTable is an SSTable file being written. Add entries through Writer,
// then call Finish to complete it or Abort to discard it.
type PendingTable struct {
	Writer *sstable.Writer
	file   *pendingFile
}

// CreateTable allocates an ID and creates a new SSTable file for streaming.
func (s *Storage) CreateTable() (*PendingTable, error) {
	file, err := s.createFile()
	if err != nil {
		return nil, err
	}
	return &PendingTable{Writer: sstable.NewWriter(file.buffered), file: file}, nil
}

// ID returns the table's ID.
func (t *PendingTable) ID() uint64 {
	return t.file.id
}

// Finish writes the index and footer, then flushes, syncs, and closes the
// file. On error the file is removed.
func (t *PendingTable) Finish() (WriteResult, sstable.Summary, error) {
	summary, err := t.Writer.Finish()
	if err != nil {
		t.file.abort()
		return WriteResult{}, sstable.Summary{}, err
	}
	result, err := t.file.finish(summary.Size)
	if err != nil {
		return WriteResult{}, sstable.Summary{}, err
	}
	return result, summary, nil
}

// Abort closes and removes the file.
func (t *PendingTable) Abort() {
	t.file.abort()
}

// pendingFile is a new table file being written through a buffer.
type pendingFile struct {
	id       uint64
	path     string
	file     *os.File
	buffered *bufio.Writer
	start    time.Time
}

// createFile allocates an ID and creates its file. The ID is taken before
// writing, so concurrent writers (flush and compaction) do not wait for each
// other; an ID whose write fails is not reused.
func (s *Storage) createFile() (*pendingFile, error) {
	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.mu.Unlock()

	path := s.tablePath(id)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return nil, err
	}
	return &pendingFile{
		id: id, path: path, file: file,
		buffered: bufio.NewWriterSize(file, writeBufferSize), start: time.Now(),
	}, nil
}

// finish flushes, syncs, and closes the file; on error it removes it.
func (p *pendingFile) finish(size uint64) (WriteResult, error) {
	if err := p.buffered.Flush(); err != nil {
		p.abort()
		return WriteResult{}, err
	}
	writeTime := time.Since(p.start)
	syncStart := time.Now()
	if err := p.file.Sync(); err != nil {
		p.abort()
		return WriteResult{}, err
	}
	syncTime := time.Since(syncStart)
	closeStart := time.Now()
	if err := p.file.Close(); err != nil {
		_ = os.Remove(p.path)
		return WriteResult{}, err
	}
	closeTime := time.Since(closeStart)
	return WriteResult{
		ID: p.id, Path: p.path, Size: int64(size),
		WriteTime: writeTime, SyncTime: syncTime, CloseTime: closeTime,
	}, nil
}

func (p *pendingFile) abort() {
	_ = p.file.Close()
	_ = os.Remove(p.path)
}

// writeFile writes a whole file with write, then finishes it.
func (s *Storage) writeFile(write func(io.Writer) (uint64, error)) (WriteResult, error) {
	file, err := s.createFile()
	if err != nil {
		return WriteResult{}, err
	}
	size, err := write(file.buffered)
	if err != nil {
		file.abort()
		return WriteResult{}, err
	}
	return file.finish(size)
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
