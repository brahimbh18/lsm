package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"lsm/internal/memtable"
)

func TestAppendReplayPreservesSequence(t *testing.T) {
	w, err := Open(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if err := w.Append([]byte{}, []byte{}, 7); err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("key"), []byte("value"), 8); err != nil {
		t.Fatal(err)
	}

	var got []memtable.Entry
	if err := w.Replay(func(entry memtable.Entry) error {
		got = append(got, entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Seq != 7 || got[1].Seq != 8 || string(got[1].Value) != "value" {
		t.Fatalf("replayed entries = %+v", got)
	}
}

func TestAppendReplayPreservesTombstone(t *testing.T) {
	w, err := Open(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if err := w.AppendEntry(memtable.Entry{Key: []byte("key"), Seq: 7, Tombstone: true}); err != nil {
		t.Fatal(err)
	}
	var got memtable.Entry
	if err := w.Replay(func(entry memtable.Entry) error {
		got = entry
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(got.Key) != "key" || !got.Tombstone || got.Value != nil || got.Seq != 7 {
		t.Fatalf("replayed tombstone = %+v", got)
	}
}

func TestReplayRejectsCorruptRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("key"), []byte("value"), 1); err != nil {
		t.Fatal(err)
	}
	if err := w.file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, 0); err != nil {
		file.Close()
		t.Fatal(err)
	}
	file.Close()
	w, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	err = w.Replay(func(memtable.Entry) error { return nil })
	if !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Replay() error = %v, want %v", err, ErrCorruptRecord)
	}
	w.Close()
}

func TestReplayTruncatesIncompleteTailBeforeAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("a"), []byte("1"), 1); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	complete, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the middle of appending a second record: a full
	// header that promises a 1-byte key and 5-byte value, but only the key.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	torn := append(encode(memtable.Entry{Key: []byte("b"), Value: []byte("value"), Seq: 2})[:headerSize], 'b')
	if _, err := file.Write(torn); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	w, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Replay(func(memtable.Entry) error { return nil }); err != nil {
		t.Fatalf("Replay() with torn tail error = %v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() != complete.Size() {
		t.Fatalf("size after replay = %v (err %v), want %d", info.Size(), err, complete.Size())
	}
	if err := w.Append([]byte("c"), []byte("3"), 3); err != nil {
		t.Fatal(err)
	}

	var got []memtable.Entry
	if err := w.Replay(func(entry memtable.Entry) error {
		got = append(got, entry)
		return nil
	}); err != nil {
		t.Fatalf("second Replay() error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Seq != 1 || got[1].Seq != 3 || string(got[1].Key) != "c" {
		t.Fatalf("replayed entries = %+v, want seq 1 (a) then seq 3 (c)", got)
	}
}

func TestReplayAppliesBatchesAllOrNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	complete := [][]memtable.Entry{
		{{Key: []byte("single"), Value: []byte("1"), Seq: 1}},
		{{Key: []byte("a"), Value: []byte("2"), Seq: 2}, {Key: []byte("b"), Seq: 3, Tombstone: true}},
	}
	if err := w.AppendBatches(complete); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	validSize, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the middle of a three-record batch: the first two
	// records reached the disk whole, the third did not reach it at all.
	torn := []memtable.Entry{
		{Key: []byte("x"), Value: []byte("4"), Seq: 4},
		{Key: []byte("y"), Value: []byte("5"), Seq: 5},
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range torn {
		if _, err := file.Write(appendRecord(nil, entry, true)); err != nil {
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	w, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var keys []string
	if err := w.Replay(func(entry memtable.Entry) error {
		keys = append(keys, string(entry.Key))
		return nil
	}); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if got := fmt.Sprint(keys); got != "[single a b]" {
		t.Fatalf("replayed keys = %s, want only the complete batches", got)
	}
	if info, err := os.Stat(path); err != nil || info.Size() != validSize.Size() {
		t.Fatalf("size after replay = %d, want %d (unfinished batch truncated)", info.Size(), validSize.Size())
	}
}
