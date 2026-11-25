// Package fsutil holds file-system durability helpers shared by the WAL,
// storage, and engine packages.
package fsutil

import "os"

// SyncDir fsyncs a directory so that entries created, renamed, or removed in
// it survive power loss. Syncing a file persists only its contents; the
// directory entry that names the file is persisted by syncing the directory.
func SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		return err
	}
	return dir.Close()
}
