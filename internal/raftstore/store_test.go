package raftstore

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"lsm/internal/raft"
)

func entries(first uint64, terms ...uint64) []raft.Entry {
	out := make([]raft.Entry, len(terms))
	for position, term := range terms {
		index := first + uint64(position)
		out[position] = raft.Entry{Index: index, Term: term, Data: fmt.Appendf(nil, "i%d-t%d", index, term)}
	}
	return out
}

func mustOpen(t *testing.T, dir string) (*Store, State) {
	t.Helper()
	store, state, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return store, state
}

func sameState(a, b State) bool {
	if a.HardState != b.HardState || len(a.Entries) != len(b.Entries) {
		return false
	}
	for index := range a.Entries {
		x, y := a.Entries[index], b.Entries[index]
		if x.Index != y.Index || x.Term != y.Term || x.Type != y.Type || !bytes.Equal(x.Data, y.Data) {
			return false
		}
	}
	return true
}

func TestNewStoreIsEmpty(t *testing.T) {
	store, state := mustOpen(t, filepath.Join(t.TempDir(), "node"))
	defer store.Close()
	if state.HardState != (raft.HardState{}) || len(state.Entries) != 0 {
		t.Fatalf("new store state = %+v, want empty", state)
	}
}

func TestSaveAndReopen(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	steps := []raft.Ready{
		{HardStateChanged: true, HardState: raft.HardState{Term: 1, Vote: 2}},
		{Entries: entries(1, 1, 1, 1)},
		{HardStateChanged: true, HardState: raft.HardState{Term: 2, Vote: 3, Commit: 1}},
		// A new leader replaces entries 3..: the log becomes [1 1 2 2].
		{Entries: entries(3, 2, 2), HardStateChanged: true, HardState: raft.HardState{Term: 2, Vote: 3, Commit: 2}},
		{Entries: []raft.Entry{{Index: 5, Term: 2, Type: raft.EntryNoop}}},
	}
	for _, rd := range steps {
		if err := store.Save(rd); err != nil {
			t.Fatal(err)
		}
	}
	store.Close()

	store, state := mustOpen(t, dir)
	defer store.Close()
	want := State{
		HardState: raft.HardState{Term: 2, Vote: 3, Commit: 2},
		Entries:   append(append(entries(1, 1, 1), entries(3, 2, 2)...), raft.Entry{Index: 5, Term: 2, Type: raft.EntryNoop}),
	}
	if !sameState(state, want) {
		t.Fatalf("reopened state = %+v\nwant %+v", state, want)
	}
}

func TestEmptyReadyWritesNothing(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	defer store.Close()
	if err := store.Save(raft.Ready{Messages: []raft.Message{{Type: raft.MsgAppendEntries}}}); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(dir, fileName)); err != nil || info.Size() != 0 {
		t.Fatalf("file size after an empty Ready = %v (err %v), want 0", info.Size(), err)
	}
}

func TestSaveRejectsAGap(t *testing.T) {
	store, _ := mustOpen(t, t.TempDir())
	defer store.Close()
	if err := store.Save(raft.Ready{Entries: entries(3, 1)}); err == nil {
		t.Fatal("saving entry 3 into an empty log succeeded, want an error")
	}
}

func TestTornLastRecordIsCutOff(t *testing.T) {
	for _, keep := range []int{1, recordHeaderSize, recordHeaderSize + 3} {
		t.Run(fmt.Sprintf("keep %d bytes of the record", keep), func(t *testing.T) {
			dir := t.TempDir()
			store, _ := mustOpen(t, dir)
			store.Save(raft.Ready{Entries: entries(1, 1, 1), HardStateChanged: true, HardState: raft.HardState{Term: 1}})
			store.Close()
			path := filepath.Join(dir, fileName)
			good, _ := os.ReadFile(path)

			// A crash in the middle of writing the next record.
			torn := appendRecord(nil, typeEntries, encodeEntries(entries(3, 1)))[:keep]
			os.WriteFile(path, append(bytes.Clone(good), torn...), 0o644)

			store, state := mustOpen(t, dir)
			if len(state.Entries) != 2 || state.HardState.Term != 1 {
				t.Fatalf("state after torn write = %+v, want the 2 saved entries", state)
			}
			if info, _ := os.Stat(path); info.Size() != int64(len(good)) {
				t.Fatalf("file is %d bytes, want the torn record cut off (%d)", info.Size(), len(good))
			}
			// New records must follow the last good one.
			if err := store.Save(raft.Ready{Entries: entries(3, 1)}); err != nil {
				t.Fatal(err)
			}
			store.Close()
			store, state = mustOpen(t, dir)
			defer store.Close()
			if len(state.Entries) != 3 {
				t.Fatalf("after saving past a torn tail: %d entries, want 3", len(state.Entries))
			}
		})
	}
}

func TestDamageBeforeTheLastRecordIsAnError(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	store.Save(raft.Ready{Entries: entries(1, 1, 1)})
	store.Save(raft.Ready{HardStateChanged: true, HardState: raft.HardState{Term: 1, Commit: 2}})
	store.Close()
	path := filepath.Join(dir, fileName)
	data, _ := os.ReadFile(path)
	data[recordHeaderSize+6] ^= 0xff // inside the first record; another follows
	os.WriteFile(path, data, 0o644)
	if _, _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open() error = %v, want %v", err, ErrCorrupt)
	}
}

// TestRandomSavesAndCrashes compares the store against a simple in-memory
// model through random saves, random reopens (a crash after a completed
// Save), and random torn writes of an unfinished Save.
func TestRandomSavesAndCrashes(t *testing.T) {
	for seed := int64(1); seed <= 50; seed++ {
		random := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		store, _ := mustOpen(t, dir)
		var model State
		term := uint64(1)
		for step := range 300 {
			var rd raft.Ready
			if random.Intn(2) == 0 {
				// Replace the log from a random point with a few new entries.
				first := uint64(random.Intn(len(model.Entries)+1)) + 1
				if random.Intn(4) == 0 {
					term++
				}
				terms := make([]uint64, random.Intn(4)+1)
				for i := range terms {
					terms[i] = term
				}
				rd.Entries = entries(first, terms...)
			}
			if random.Intn(2) == 0 {
				rd.HardStateChanged = true
				rd.HardState = raft.HardState{Term: term, Vote: raft.NodeID(random.Intn(4)), Commit: uint64(random.Intn(3))}
			}
			switch random.Intn(10) {
			case 0:
				// Crash during this Save: only part of its bytes reach the file.
				path := filepath.Join(dir, fileName)
				buf, _, err := store.encode(rd) // exactly the bytes Save would write
				if err != nil {
					t.Fatal(err)
				}
				store.Close()
				if len(buf) > 0 {
					file, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
					file.Write(buf[:random.Intn(len(buf))])
					file.Close()
				}
				var state State
				store, state = mustOpen(t, dir)
				// Valid outcomes: nothing of this Save survived, or (when it
				// had both records) its complete entries record without the
				// torn HardState record after it.
				withEntries := model
				if len(rd.Entries) > 0 {
					first := rd.Entries[0].Index
					withEntries.Entries = append(append([]raft.Entry(nil), model.Entries[:first-1]...), rd.Entries...)
				}
				switch {
				case sameState(state, model):
				case len(rd.Entries) > 0 && rd.HardStateChanged && sameState(state, withEntries):
					model = withEntries
				default:
					t.Fatalf("seed %d step %d: state after a torn Save = %+v, want %+v", seed, step, state, model)
				}
				continue
			case 1:
				// Crash after a completed Save: reopen.
				store.Close()
				var state State
				store, state = mustOpen(t, dir)
				if !sameState(state, model) {
					t.Fatalf("seed %d step %d: reopened %+v, want %+v", seed, step, state, model)
				}
			}
			if err := store.Save(rd); err != nil {
				t.Fatalf("seed %d step %d: %v", seed, step, err)
			}
			if len(rd.Entries) > 0 {
				first := rd.Entries[0].Index
				model.Entries = append(model.Entries[:first-1], rd.Entries...)
			}
			if rd.HardStateChanged {
				model.HardState = rd.HardState
			}
		}
		store.Close()
		store, state := mustOpen(t, dir)
		store.Close()
		if !sameState(state, model) {
			t.Fatalf("seed %d: final state %+v, want %+v", seed, state, model)
		}
	}
}

func TestCompactionRewritesTheFileSmaller(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	terms := make([]uint64, 200)
	for i := range terms {
		terms[i] = 1
	}
	store.Save(raft.Ready{Entries: entries(1, terms...), HardStateChanged: true, HardState: raft.HardState{Term: 1, Commit: 200}})
	path := filepath.Join(dir, fileName)
	before, _ := os.Stat(path)
	if err := store.Save(raft.Ready{Compacted: &raft.Snapshot{Index: 190, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size()/5 {
		t.Fatalf("file is %d bytes after compacting 190 of 200 entries (was %d)", after.Size(), before.Size())
	}
	// Appends after a rewrite go to the new file.
	store.Save(raft.Ready{Entries: entries(201, 2)})
	store.Close()
	store, state := mustOpen(t, dir)
	defer store.Close()
	if state.Snapshot.Index != 190 || len(state.Entries) != 11 || state.Entries[0].Index != 191 ||
		state.Entries[10].Index != 201 || state.HardState.Commit != 200 {
		t.Fatalf("reopened: snapshot %+v, %d entries from %d, hardstate %+v",
			state.Snapshot, len(state.Entries), state.Entries[0].Index, state.HardState)
	}
}

func TestInstalledSnapshotReplacesTheLog(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	store.Save(raft.Ready{Entries: entries(1, 1, 1, 1)})
	err := store.Save(raft.Ready{Snapshot: &raft.Snapshot{Index: 10, Term: 3, Data: []byte("ignored")},
		Entries: entries(11, 3), HardStateChanged: true, HardState: raft.HardState{Term: 3, Commit: 10}})
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
	store, state := mustOpen(t, dir)
	defer store.Close()
	if state.Snapshot.Index != 10 || state.Snapshot.Term != 3 || len(state.Entries) != 1 || state.Entries[0].Index != 11 {
		t.Fatalf("reopened after install: snapshot %+v, entries %+v", state.Snapshot, state.Entries)
	}
	if state.Snapshot.Data != nil {
		t.Fatal("snapshot data was stored; the caller keeps it")
	}
}

func TestCrashDuringRewriteKeepsTheOldFile(t *testing.T) {
	dir := t.TempDir()
	store, _ := mustOpen(t, dir)
	store.Save(raft.Ready{Entries: entries(1, 1, 1, 1), HardStateChanged: true, HardState: raft.HardState{Term: 1, Commit: 3}})
	store.Close()
	// A rewrite crashed after writing part of the new file, before the rename.
	os.WriteFile(filepath.Join(dir, fileName+".tmp"), []byte("half a new file"), 0o644)
	store, state := mustOpen(t, dir)
	defer store.Close()
	if len(state.Entries) != 3 || state.HardState.Commit != 3 {
		t.Fatalf("state = %+v, want the old file's 3 entries", state)
	}
	// The next compaction replaces the leftover temporary file.
	if err := store.Save(raft.Ready{Compacted: &raft.Snapshot{Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
}
