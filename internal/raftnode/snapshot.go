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
)

// The state machine's latest snapshot is kept in one file next to the Raft
// log: index (u64) | term (u64) | CRC-32C of data (u32) | data. It is written
// before the Raft log drops the entries it replaces, so after any crash the
// file covers at least everything the log no longer has.
const snapshotFileName = "snapshot"

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// writeSnapshot replaces the snapshot file atomically: write a temporary
// file, fsync, rename, fsync the directory.
func writeSnapshot(dir string, snapshot raft.Snapshot) error {
	buf := make([]byte, 0, 20+len(snapshot.Data))
	buf = binary.BigEndian.AppendUint64(buf, snapshot.Index)
	buf = binary.BigEndian.AppendUint64(buf, snapshot.Term)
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

// readSnapshot loads the snapshot file; a missing file is a zero snapshot.
func readSnapshot(dir string) (raft.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(dir, snapshotFileName))
	if errors.Is(err, os.ErrNotExist) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, err
	}
	if len(data) < 20 {
		return raft.Snapshot{}, fmt.Errorf("raftnode: snapshot file is %d bytes", len(data))
	}
	snapshot := raft.Snapshot{
		Index: binary.BigEndian.Uint64(data[0:8]),
		Term:  binary.BigEndian.Uint64(data[8:16]),
		Data:  data[20:],
	}
	if crc32.Checksum(snapshot.Data, crcTable) != binary.BigEndian.Uint32(data[16:20]) {
		return raft.Snapshot{}, errors.New("raftnode: snapshot file checksum mismatch")
	}
	return snapshot, nil
}
