// Package raftstore saves one Raft node's persistent state (its HardState
// and log) in a single append-only file, following the rules on raft.Ready.
//
// File format: a sequence of records, all integers big-endian.
//
//	record    = length (uint32) | crc (uint32) | type (uint8) | body
//	            length counts type + body; crc is CRC-32C of type + body
//	type 1    = entries:   count (uint32), then per entry:
//	                       index (uint64) | term (uint64) | entry type (uint8) |
//	                       data length (uint32) | data
//	            The log is replaced from the first entry's index on.
//	type 2    = hardstate: term (uint64) | vote (uint64) | commit (uint64)
//
// Opening the file replays every record in order. A torn last record (from a
// crash in the middle of a write) is cut off; a damaged record followed by
// more data is reported as corruption. Old records are never rewritten, so
// the file only grows; snapshots (a later step) will let it be compacted.
package raftstore

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"lsm/internal/fsutil"
	"lsm/internal/raft"
)

// ErrCorrupt is returned by Open when the file is damaged somewhere other
// than its last record.
var ErrCorrupt = errors.New("raftstore: corrupt file")

const (
	fileName         = "raft.log"
	recordHeaderSize = 8 // length + crc
	typeEntries      = 1
	typeHardState    = 2
	// maxRecordSize guards against allocating a huge buffer for a damaged
	// length field.
	maxRecordSize = 256 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// State is what a node saved before it stopped: pass it to raft.Config.
type State struct {
	HardState raft.HardState
	Entries   []raft.Entry
}

// Store is an open state file. It is not safe for concurrent use: the
// node's single driving loop calls Save.
type Store struct {
	file    *os.File
	entries uint64 // how many entries the saved log holds
}

// Open opens (or creates) the state file in dir and returns the saved state.
func Open(dir string) (*Store, State, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, State{}, err
	}
	path := filepath.Join(dir, fileName)
	_, statErr := os.Stat(path)
	created := os.IsNotExist(statErr)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, State{}, err
	}
	if created {
		// Make the new file's name durable before anything relies on it.
		if err := fsutil.SyncDir(dir); err != nil {
			_ = file.Close()
			return nil, State{}, err
		}
	}
	state, validEnd, err := load(file)
	if err != nil {
		_ = file.Close()
		return nil, State{}, fmt.Errorf("%s: %w", path, err)
	}
	// Cut off a torn last record so new records follow the last good one.
	if info, err := file.Stat(); err == nil && info.Size() > validEnd {
		if err := file.Truncate(validEnd); err != nil {
			_ = file.Close()
			return nil, State{}, err
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			return nil, State{}, err
		}
	}
	if _, err := file.Seek(validEnd, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, State{}, err
	}
	return &Store{file: file, entries: uint64(len(state.Entries))}, state, nil
}

// Save stores what rd asks to save and makes it durable (fsync) before
// returning. The caller must call it before sending rd.Messages.
func (s *Store) Save(rd raft.Ready) error {
	buf, entries, err := s.encode(rd)
	if err != nil || len(buf) == 0 {
		return err
	}
	if _, err := s.file.Write(buf); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.entries = entries
	return nil
}

// encode returns the records Save writes for rd, and how many entries the
// saved log will hold afterwards.
func (s *Store) encode(rd raft.Ready) ([]byte, uint64, error) {
	var buf []byte
	entries := s.entries
	// Entries before the HardState: if a crash tears the write, a saved
	// commit index never points past saved entries.
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		if first > entries+1 {
			return nil, 0, fmt.Errorf("raftstore: entries from %d would leave a gap after %d saved entries", first, entries)
		}
		buf = appendRecord(buf, typeEntries, encodeEntries(rd.Entries))
		entries = first - 1 + uint64(len(rd.Entries))
	}
	if rd.HardStateChanged {
		buf = appendRecord(buf, typeHardState, encodeHardState(rd.HardState))
	}
	return buf, entries, nil
}

// Close closes the file.
func (s *Store) Close() error {
	return s.file.Close()
}

func appendRecord(buf []byte, recordType byte, body []byte) []byte {
	payload := append([]byte{recordType}, body...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(payload)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(payload, crcTable))
	return append(buf, payload...)
}

func encodeEntries(entries []raft.Entry) []byte {
	var body []byte
	body = binary.BigEndian.AppendUint32(body, uint32(len(entries)))
	for _, entry := range entries {
		body = binary.BigEndian.AppendUint64(body, entry.Index)
		body = binary.BigEndian.AppendUint64(body, entry.Term)
		body = append(body, byte(entry.Type))
		body = binary.BigEndian.AppendUint32(body, uint32(len(entry.Data)))
		body = append(body, entry.Data...)
	}
	return body
}

func encodeHardState(hardState raft.HardState) []byte {
	var body []byte
	body = binary.BigEndian.AppendUint64(body, hardState.Term)
	body = binary.BigEndian.AppendUint64(body, uint64(hardState.Vote))
	body = binary.BigEndian.AppendUint64(body, hardState.Commit)
	return body
}

// load replays every record and returns the state and the offset just past
// the last good record.
func load(file *os.File) (State, int64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return State{}, 0, err
	}
	reader := bufio.NewReader(file)
	var state State
	var offset int64
	for {
		header := make([]byte, recordHeaderSize)
		if _, err := io.ReadFull(reader, header); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return state, offset, nil // clean end, or a torn header
			}
			return State{}, 0, err
		}
		length := binary.BigEndian.Uint32(header[0:4])
		if length == 0 || length > maxRecordSize {
			if atEnd(reader) {
				return state, offset, nil // torn: garbage where the last record was being written
			}
			return State{}, 0, fmt.Errorf("%w: bad record length %d at offset %d", ErrCorrupt, length, offset)
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return state, offset, nil // torn body
			}
			return State{}, 0, err
		}
		if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(header[4:8]) {
			if atEnd(reader) {
				return state, offset, nil // the last record was torn
			}
			return State{}, 0, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorrupt, offset)
		}
		if err := apply(&state, payload[0], payload[1:]); err != nil {
			return State{}, 0, fmt.Errorf("%w: record at offset %d: %v", ErrCorrupt, offset, err)
		}
		offset += recordHeaderSize + int64(length)
	}
}

func atEnd(reader *bufio.Reader) bool {
	_, err := reader.Peek(1)
	return err == io.EOF
}

func apply(state *State, recordType byte, body []byte) error {
	switch recordType {
	case typeHardState:
		if len(body) != 24 {
			return fmt.Errorf("hardstate record has %d bytes, want 24", len(body))
		}
		state.HardState = raft.HardState{
			Term:   binary.BigEndian.Uint64(body[0:8]),
			Vote:   raft.NodeID(binary.BigEndian.Uint64(body[8:16])),
			Commit: binary.BigEndian.Uint64(body[16:24]),
		}
		return nil
	case typeEntries:
		entries, err := decodeEntries(body)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return errors.New("empty entries record")
		}
		first := entries[0].Index
		if first == 0 || first > uint64(len(state.Entries))+1 {
			return fmt.Errorf("entries from %d leave a gap after %d entries", first, len(state.Entries))
		}
		for position, entry := range entries {
			if entry.Index != first+uint64(position) {
				return fmt.Errorf("entry index %d out of sequence", entry.Index)
			}
		}
		state.Entries = append(state.Entries[:first-1], entries...)
		return nil
	default:
		return fmt.Errorf("unknown record type %d", recordType)
	}
}

func decodeEntries(body []byte) ([]raft.Entry, error) {
	if len(body) < 4 {
		return nil, errors.New("short entries record")
	}
	count := binary.BigEndian.Uint32(body[0:4])
	body = body[4:]
	entries := make([]raft.Entry, 0, min(count, 1<<16))
	for range count {
		if len(body) < 21 {
			return nil, errors.New("short entry")
		}
		entry := raft.Entry{
			Index: binary.BigEndian.Uint64(body[0:8]),
			Term:  binary.BigEndian.Uint64(body[8:16]),
			Type:  raft.EntryType(body[16]),
		}
		dataLength := binary.BigEndian.Uint32(body[17:21])
		body = body[21:]
		if uint64(len(body)) < uint64(dataLength) {
			return nil, errors.New("short entry data")
		}
		if dataLength > 0 {
			entry.Data = append([]byte(nil), body[:dataLength]...)
		}
		body = body[dataLength:]
		entries = append(entries, entry)
	}
	if len(body) != 0 {
		return nil, errors.New("trailing bytes in entries record")
	}
	return entries, nil
}
