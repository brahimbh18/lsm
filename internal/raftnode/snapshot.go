package raftnode

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"lsm/internal/fsutil"
	"lsm/internal/raft"
	"lsm/internal/raftstore"
)

// The state machine's latest snapshot is kept in one file next to the Raft
// log: index (u64) | term (u64) | voter count (u32) | voters (u64 each) |
// learner count (u32) | learners (u64 each) | CRC-32C of data (u32) | data.
// It is written before the Raft log drops the entries it replaces, so after
// any crash the file covers at least everything the log no longer has.
const snapshotFileName = "snapshot"

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// writeSnapshot replaces the snapshot file atomically: write a temporary
// file, fsync, rename, fsync the directory.
func writeSnapshot(dir string, snapshot raft.Snapshot) error {
	buf := make([]byte, 0, 32+len(snapshot.Data))
	buf = binary.BigEndian.AppendUint64(buf, snapshot.Index)
	buf = binary.BigEndian.AppendUint64(buf, snapshot.Term)
	for _, nodes := range [][]raft.NodeID{snapshot.Voters, snapshot.Learners} {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(nodes)))
		for _, id := range nodes {
			buf = binary.BigEndian.AppendUint64(buf, uint64(id))
		}
	}
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(snapshot.Data, crcTable))
	buf = append(buf, snapshot.Data...)
	path := filepath.Join(dir, snapshotFileName)
	temp := path + ".tmp"
	file, err := os.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(buf); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	return fsutil.SyncDir(dir)
}

// Seed initializes a new group's Raft state in dir from a snapshot: the
// snapshot file, and a Raft log that starts after it with the snapshot's
// term and commit index. A node started on dir then begins with the
// snapshot's state applied, and any replica missing that state (a node
// added later) receives the snapshot from the leader. Every replica seeded
// with the same snapshot starts identical.
func Seed(dir string, snapshot raft.Snapshot) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := writeSnapshot(dir, snapshot); err != nil {
		return err
	}
	store, _, err := raftstore.Open(dir)
	if err != nil {
		return err
	}
	err = store.Save(raft.Ready{Snapshot: &snapshot, HardStateChanged: true,
		HardState: raft.HardState{Term: snapshot.Term, Commit: snapshot.Index}})
	if closeErr := store.Close(); err == nil {
		err = closeErr
	}
	return err
}

// readSnapshot loads the snapshot file; a missing file is a zero snapshot.
func readSnapshot(dir string) (raft.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(dir, snapshotFileName))
	if errors.Is(err, os.ErrNotExist) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, err
	}
	short := fmt.Errorf("raftnode: snapshot file is truncated (%d bytes)", len(data))
	if len(data) < 16 {
		return raft.Snapshot{}, short
	}
	snapshot := raft.Snapshot{Index: binary.BigEndian.Uint64(data[0:8]), Term: binary.BigEndian.Uint64(data[8:16])}
	rest := data[16:]
	for _, nodes := range []*[]raft.NodeID{&snapshot.Voters, &snapshot.Learners} {
		if len(rest) < 4 {
			return raft.Snapshot{}, short
		}
		count := binary.BigEndian.Uint32(rest[0:4])
		rest = rest[4:]
		if uint64(len(rest)) < uint64(count)*8 {
			return raft.Snapshot{}, short
		}
		for index := range count {
			*nodes = append(*nodes, raft.NodeID(binary.BigEndian.Uint64(rest[index*8:])))
		}
		rest = rest[count*8:]
	}
	if len(rest) < 4 {
		return raft.Snapshot{}, short
	}
	snapshot.Data = rest[4:]
	if crc32.Checksum(snapshot.Data, crcTable) != binary.BigEndian.Uint32(rest[0:4]) {
		return raft.Snapshot{}, errors.New("raftnode: snapshot file checksum mismatch")
	}
	return snapshot, nil
}
