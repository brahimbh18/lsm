package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"lsm/internal/fsutil"
	"lsm/internal/memtable"
	"lsm/internal/storage/sstable"
)

func TestStorageWritePersistsSSTableBytes(t *testing.T) {
	directory := t.TempDir()
	storage, err := NewStorage(directory)
	if err != nil {
		t.Fatalf("NewStorage() error = %v", err)
	}

	first := &sstable.SSTable{Data: []byte("first table")}
	second := &sstable.SSTable{Data: []byte("second table")}
	if err := storage.Write(first); err != nil {
		t.Fatalf("first Write() error = %v", err)
	}
	if err := storage.Write(second); err != nil {
		t.Fatalf("second Write() error = %v", err)
	}

	for _, test := range []struct {
		name string
		want []byte
	}{
		{name: "000001.sst", want: first.Data},
		{name: "000002.sst", want: second.Data},
	} {
		got, err := os.ReadFile(filepath.Join(directory, test.name))
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", test.name, err)
		}
		if !bytes.Equal(got, test.want) {
			t.Fatalf("%s = %q, want %q", test.name, got, test.want)
		}
	}
}

func TestStorageContinuesSequenceAcrossOpen(t *testing.T) {
	directory := t.TempDir()
	firstStorage, err := NewStorage(directory)
	if err != nil {
		t.Fatalf("first NewStorage() error = %v", err)
	}
	if err := firstStorage.Write(&sstable.SSTable{Data: []byte("first")}); err != nil {
		t.Fatalf("first Write() error = %v", err)
	}

	secondStorage, err := NewStorage(directory)
	if err != nil {
		t.Fatalf("second NewStorage() error = %v", err)
	}
	if err := secondStorage.Write(&sstable.SSTable{Data: []byte("second")}); err != nil {
		t.Fatalf("second Write() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(directory, "000002.sst")); err != nil {
		t.Fatalf("expected second SSTable file: %v", err)
	}
}

func TestWriteManifestSyncsDirectoryAfterRename(t *testing.T) {
	directory := t.TempDir()
	var synced []string
	syncDir = func(path string) error {
		// The rename must already have happened when the directory is synced.
		if _, err := os.Stat(filepath.Join(path, "MANIFEST")); err != nil {
			t.Errorf("MANIFEST missing at directory sync: %v", err)
		}
		synced = append(synced, path)
		return nil
	}
	t.Cleanup(func() { syncDir = fsutil.SyncDir })

	if err := WriteManifest(directory, Manifest{MinLiveWALID: 3}); err != nil {
		t.Fatalf("WriteManifest() error = %v", err)
	}
	if len(synced) != 1 || synced[0] != directory {
		t.Fatalf("synced directories = %v, want [%s]", synced, directory)
	}
	manifest, err := ReadManifest(directory)
	if err != nil || manifest.MinLiveWALID != 3 {
		t.Fatalf("ReadManifest() = %+v, %v", manifest, err)
	}
}

func TestWriteTableStreamsSameBytesAsBuild(t *testing.T) {
	table := memtable.New(0)
	for index := range 1000 {
		if err := table.Put(fmt.Appendf(nil, "key-%04d", index), bytes.Repeat([]byte{'v'}, 50)); err != nil {
			t.Fatal(err)
		}
	}
	built, err := sstable.NewBuilder().Build(table)
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	result, summary, err := store.WriteTable(func(writer *sstable.Writer) error {
		for entry := range table.All() {
			if err := writer.Add(entry); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	streamed, err := os.ReadFile(result.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(streamed, built.Data) {
		t.Fatal("streamed table differs from Build output")
	}
	if summary.Entries != 1000 || summary.Size != uint64(len(built.Data)) || result.Size != int64(len(built.Data)) ||
		string(summary.Smallest) != "key-0000" || string(summary.Largest) != "key-0999" {
		t.Fatalf("summary = %+v, result = %+v", summary, result)
	}
}

func TestWriteTableFailureRemovesFileAndKeepsAllocating(t *testing.T) {
	directory := t.TempDir()
	store, err := NewStorage(directory)
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected fill failure")
	if _, _, err := store.WriteTable(func(writer *sstable.Writer) error {
		_ = writer.Add(memtable.Entry{Key: []byte("a"), Value: []byte("1")})
		return injected
	}); !errors.Is(err, injected) {
		t.Fatalf("WriteTable() error = %v, want %v", err, injected)
	}
	if files, _ := filepath.Glob(filepath.Join(directory, "*.sst")); len(files) != 0 {
		t.Fatalf("partial table left behind: %v", files)
	}
	// Before, a failed write left its file at the next ID and every later
	// write failed with "file exists".
	if _, _, err := store.WriteTable(func(*sstable.Writer) error { return nil }); err != nil {
		t.Fatalf("WriteTable() after a failure error = %v", err)
	}
}
