package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"lsm/internal/fsutil"
)

// syncDir is replaced in tests to observe directory syncs.
var syncDir = fsutil.SyncDir

type TableMeta struct {
	ID       uint64 `json:"id"`
	Level    int    `json:"level"`
	Size     uint64 `json:"size"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

type Manifest struct {
	Tables       []TableMeta `json:"tables"`
	MinLiveWALID uint64      `json:"min_live_wal_id,omitempty"`
	// MaxSequence is the highest sequence number ever installed in an
	// SSTable. It never decreases, even when compaction drops the entry that
	// carried it, so recovery can restore the sequence counter without
	// reading any table.
	MaxSequence uint64 `json:"max_sequence,omitempty"`
}

// ManifestExists reports whether directory contains a MANIFEST file.
func ManifestExists(directory string) (bool, error) {
	_, err := os.Stat(filepath.Join(directory, "MANIFEST"))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func ReadManifest(directory string) (Manifest, error) {
	data, err := os.ReadFile(filepath.Join(directory, "MANIFEST"))
	if os.IsNotExist(err) {
		return Manifest{}, nil
	}
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	return manifest, nil
}

// WriteManifest atomically replaces directory/MANIFEST and then syncs
// directory. When it returns nil, the new manifest and every SSTable created
// in directory before the call are durable, so callers may then delete the
// WALs and compaction inputs that the manifest no longer needs.
func WriteManifest(directory string, manifest Manifest) error {
	data, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("encode manifest: %w", err)
	}
	tempPath := filepath.Join(directory, "MANIFEST.tmp")
	if err := os.WriteFile(tempPath, data, 0644); err != nil {
		return err
	}
	file, err := os.OpenFile(tempPath, os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, filepath.Join(directory, "MANIFEST")); err != nil {
		return err
	}
	return syncDir(directory)
}
