package kv

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"lsm/internal/fsutil"
)

// Snapshot returns the whole database as a tar archive of an engine
// checkpoint, and the applied index it covers. Checkpoint flushes the
// memtables, so everything up to the index is durable on return, which the
// Raft log needs before it drops the entries the snapshot replaces.
//
// It runs on the Raft loop, which is also the only caller of Apply, so the
// state cannot change while the checkpoint is taken.
func (m *Machine) Snapshot() ([]byte, uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	temp := m.dir + ".snapshot"
	if err := os.RemoveAll(temp); err != nil {
		return nil, 0, err
	}
	defer os.RemoveAll(temp)
	if err := m.db.Checkpoint(temp); err != nil {
		return nil, 0, fmt.Errorf("kv: checkpoint: %w", err)
	}
	data, err := tarDirectory(temp)
	if err != nil {
		return nil, 0, err
	}
	return data, m.applied, nil
}

// Restore replaces the database with a snapshot's contents. A marker file
// covers a crash in the middle: Open then discards the half-restored
// database, and the runtime restores again from its snapshot file.
func (m *Machine) Restore(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	marker := m.dir + ".restoring"
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		return err
	}
	if err := fsutil.SyncDir(filepath.Dir(m.dir)); err != nil {
		return err
	}
	if err := m.db.Close(); err != nil {
		return err
	}
	m.db = nil
	if err := os.RemoveAll(m.dir); err != nil {
		return err
	}
	if err := untar(data, m.dir); err != nil {
		return fmt.Errorf("kv: restore snapshot: %w", err)
	}
	if err := m.openLocked(); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return err
	}
	m.cond.Broadcast()
	return nil
}

func tarDirectory(dir string) ([]byte, error) {
	var buf bytes.Buffer
	writer := tar.NewWriter(&buf)
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || path == dir {
			return err
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = filepath.ToSlash(name)
		if err := writer.WriteHeader(header); err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			file, err := os.Open(path)
			if err != nil {
				return err
			}
			defer file.Close()
			_, err = io.Copy(writer, file)
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func untar(data []byte, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	reader := tar.NewReader(bytes.NewReader(data))
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.FromSlash(header.Name)
		if filepath.IsAbs(name) || strings.HasPrefix(filepath.Clean(name), "..") {
			return fmt.Errorf("unsafe path %q in snapshot", header.Name)
		}
		target := filepath.Join(dir, name)
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			if _, err := io.Copy(file, reader); err != nil {
				file.Close()
				return err
			}
			if err := file.Close(); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported entry %q in snapshot", header.Name)
		}
	}
}
