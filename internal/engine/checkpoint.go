package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"lsm/internal/storage"
)

// ErrCheckpointExists is returned when the checkpoint directory is not empty.
var ErrCheckpointExists = errors.New("checkpoint directory already exists and is not empty")

// linkFile creates a hard link; tests replace it to exercise the copy path.
var linkFile = os.Link

// Checkpoint writes a consistent, openable copy of the database to dir,
// which must not exist or must be empty. The copy holds every write that
// completed before Checkpoint was called; writes made while it runs may or
// may not be included. Open(Options{DataDir: dir}) opens it as a separate
// database.
//
// It flushes the memtables, then hard-links the current SSTables into
// dir/tables and writes a MANIFEST listing them. SSTables never change after
// they are written, so a link is a cheap, consistent copy that stays valid
// even after this database compacts the original file away. When a link is
// not possible (for example across filesystems) the file is copied.
func (db *DB) Checkpoint(dir string) error {
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		return ErrCheckpointExists
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := db.Flush(); err != nil {
		return fmt.Errorf("flush before checkpoint: %w", err)
	}

	// Snapshot the manifest and pin its tables so compaction cannot delete
	// them while they are linked.
	db.mu.Lock()
	manifest := db.manifest
	manifest.Tables = append([]storage.TableMeta(nil), db.manifest.Tables...)
	for _, table := range manifest.Tables {
		db.tableRefs[table.ID]++
	}
	db.mu.Unlock()
	defer db.releaseTableRefs(manifest.Tables)

	tablesDir := filepath.Join(dir, "tables")
	walDir := filepath.Join(dir, "wal")
	for _, directory := range []string{tablesDir, walDir} {
		if err := os.MkdirAll(directory, 0755); err != nil {
			return err
		}
	}
	for _, table := range manifest.Tables {
		name := fmt.Sprintf("%06d.sst", table.ID)
		if err := linkOrCopy(filepath.Join(db.tablesDir, name), filepath.Join(tablesDir, name)); err != nil {
			return fmt.Errorf("checkpoint SSTable %s: %w", name, err)
		}
	}
	// The checkpoint has no WALs: everything is in its tables. WriteManifest
	// syncs tables/, which also makes the new links durable.
	if err := storage.WriteManifest(tablesDir, manifest); err != nil {
		return err
	}
	for _, directory := range []string{walDir, dir, filepath.Dir(dir)} {
		if err := syncDir(directory); err != nil {
			return err
		}
	}
	return nil
}

// linkOrCopy hard-links source to target, or copies and syncs it when a link
// cannot be made.
func linkOrCopy(source, target string) error {
	if err := linkFile(source, target); err == nil {
		return nil
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
