package kv

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"lsm/internal/engine"
	"lsm/internal/raft"
	"lsm/internal/raftnode"
	"lsm/internal/transport"
)

func openMachine(t *testing.T, dir string) *Machine {
	t.Helper()
	machine, err := Open(dir, engine.Options{SyncPolicy: engine.SyncPolicyNever})
	if err != nil {
		t.Fatal(err)
	}
	return machine
}

func put(key, value string) Command {
	return Command{Ops: []Op{{Key: []byte(key), Value: []byte(value)}}}
}

func TestCommandRoundTrip(t *testing.T) {
	command := Command{Ops: []Op{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Delete: true},
		{Key: []byte("empty"), Value: []byte{}},
	}}
	got, err := DecodeCommand(command.Encode())
	if err != nil || !reflect.DeepEqual(got, command) {
		t.Fatalf("round trip = %+v, %v; want %+v", got, err, command)
	}
	encoded := command.Encode()
	for cut := range len(encoded) {
		if _, err := DecodeCommand(encoded[:cut]); err == nil {
			t.Fatalf("decoding %d of %d bytes succeeded", cut, len(encoded))
		}
	}
}

func TestApplyWritesCommandsAndAppliedIndexTogether(t *testing.T) {
	machine := openMachine(t, t.TempDir())
	defer machine.Close()
	entries := []raft.Entry{
		{Index: 1, Term: 1, Type: raft.EntryNoop},
		{Index: 2, Term: 1, Data: put("a", "1").Encode()},
		{Index: 3, Term: 1, Data: Command{Ops: []Op{{Key: []byte("a"), Delete: true}, {Key: []byte("b"), Value: []byte("2")}}}.Encode()},
	}
	if err := machine.Apply(entries); err != nil {
		t.Fatal(err)
	}
	if machine.Applied() != 3 {
		t.Fatalf("Applied = %d, want 3", machine.Applied())
	}
	if _, ok, _ := machine.Get([]byte("a")); ok {
		t.Fatal("a still exists after the delete in entry 3")
	}
	if value, ok, _ := machine.Get([]byte("b")); !ok || string(value) != "2" {
		t.Fatalf("Get(b) = %q, %v", value, ok)
	}
}

func TestMalformedCommandIsSkippedButCountsAsApplied(t *testing.T) {
	machine := openMachine(t, t.TempDir())
	defer machine.Close()
	if err := machine.Apply([]raft.Entry{{Index: 1, Term: 1, Data: []byte{0xff}}}); err != nil {
		t.Fatal(err)
	}
	if machine.Applied() != 1 {
		t.Fatalf("Applied = %d, want 1", machine.Applied())
	}
}

func TestCommandsCannotTouchReservedKeys(t *testing.T) {
	machine := openMachine(t, t.TempDir())
	defer machine.Close()
	evil := put(ReservedPrefix+"applied", "\xff\xff\xff\xff\xff\xff\xff\xff")
	if err := machine.Apply([]raft.Entry{{Index: 1, Term: 1, Data: evil.Encode()}}); err != nil {
		t.Fatal(err)
	}
	if machine.Applied() != 1 {
		t.Fatalf("applied index after a command on a reserved key = %d; want 1", machine.Applied())
	}
	if _, _, err := machine.Get([]byte(ReservedPrefix + "applied")); err != ErrReservedKey {
		t.Fatalf("Get on a reserved key: err = %v, want %v", err, ErrReservedKey)
	}
}

func TestAppliedIndexSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	machine := openMachine(t, dir)
	machine.Apply([]raft.Entry{{Index: 1, Term: 1, Type: raft.EntryNoop}, {Index: 2, Term: 1, Data: put("k", "v").Encode()}})
	machine.Close()

	machine = openMachine(t, dir)
	defer machine.Close()
	if machine.Applied() != 2 {
		t.Fatalf("applied after reopen = %d; want 2", machine.Applied())
	}
}

func TestWaitApplied(t *testing.T) {
	machine := openMachine(t, t.TempDir())
	defer machine.Close()
	done := make(chan struct{})
	reached := make(chan bool, 1)
	go func() { reached <- machine.WaitApplied(2, done) }()
	machine.Apply([]raft.Entry{{Index: 1, Term: 1, Type: raft.EntryNoop}})
	machine.Apply([]raft.Entry{{Index: 2, Term: 1, Type: raft.EntryNoop}})
	if !<-reached {
		t.Fatal("WaitApplied(2) returned false after index 2 was applied")
	}
	close(done)
	if machine.WaitApplied(10, done) {
		t.Fatal("WaitApplied with a closed done channel reported success")
	}
}

// TestReplicatedKVCluster runs three nodes, each with its own LSM engine,
// over real TCP. Writes proposed on the leader appear in every engine, and a
// restarted node resumes from its stored applied index.
func TestReplicatedKVCluster(t *testing.T) {
	ids := []raft.NodeID{1, 2, 3}
	dir := t.TempDir()
	addrs := map[raft.NodeID]string{}
	for _, id := range ids {
		listener, _ := net.Listen("tcp", "127.0.0.1:0")
		addrs[id] = listener.Addr().String()
		listener.Close()
	}
	type member struct {
		node      *raftnode.Node
		machine   *Machine
		transport *transport.Transport
	}
	var mu sync.Mutex
	members := map[raft.NodeID]*member{}
	start := func(id raft.NodeID) {
		t.Helper()
		peers := map[raft.NodeID]string{}
		for other, addr := range addrs {
			if other != id {
				peers[other] = addr
			}
		}
		machine := openMachine(t, filepath.Join(dir, fmt.Sprint(id), "db"))
		tr, err := transport.Start(transport.Config{ListenAddr: addrs[id], Peers: peers, Logf: func(string, ...any) {},
			Handler: func(_ uint64, m raft.Message) {
				mu.Lock()
				target := members[m.To]
				mu.Unlock()
				if target != nil && target.node != nil {
					target.node.Step(m)
				}
			}})
		if err != nil {
			t.Fatal(err)
		}
		node, err := raftnode.Start(raftnode.Config{ID: id, Peers: ids, Dir: filepath.Join(dir, fmt.Sprint(id), "raft"),
			TickInterval: 5 * time.Millisecond, Transport: tr.Group(0), StateMachine: machine})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		members[id] = &member{node: node, machine: machine, transport: tr}
		mu.Unlock()
	}
	stop := func(id raft.NodeID) {
		mu.Lock()
		m := members[id]
		delete(members, id)
		mu.Unlock()
		m.node.Stop()
		m.transport.Close()
		m.machine.Close()
	}
	for _, id := range ids {
		start(id)
	}
	defer func() {
		for _, id := range ids {
			if members[id] != nil {
				stop(id)
			}
		}
	}()
	leaderID := func() raft.NodeID {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			for id, m := range members {
				if m.node.Status().State == raft.Leader {
					mu.Unlock()
					return id
				}
			}
			mu.Unlock()
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("no leader")
		return raft.None
	}
	propose := func(command Command) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := members[leaderID()].node.Propose(ctx, command.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	for index := range 20 {
		propose(put(fmt.Sprintf("key-%02d", index), fmt.Sprintf("value-%d", index)))
	}
	propose(Command{Ops: []Op{{Key: []byte("key-00"), Delete: true}}})

	check := func(id raft.NodeID) bool {
		m := members[id]
		if _, ok, _ := m.machine.Get([]byte("key-00")); ok {
			return false
		}
		for index := 1; index < 20; index++ {
			value, ok, _ := m.machine.Get(fmt.Appendf(nil, "key-%02d", index))
			if !ok || !bytes.Equal(value, fmt.Appendf(nil, "value-%d", index)) {
				return false
			}
		}
		return true
	}
	waitAll := func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, id := range ids {
				ok = ok && check(id)
			}
			if ok {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("engines did not converge")
	}
	waitAll()

	// Restart a follower: it resumes from its stored applied index.
	var follower raft.NodeID
	for _, id := range ids {
		if id != leaderID() {
			follower = id
			break
		}
	}
	applied := members[follower].machine.Applied()
	stop(follower)
	start(follower)
	if got := members[follower].machine.Applied(); got != applied {
		t.Fatalf("applied after restart = %d, want %d (stored with the data)", got, applied)
	}
	propose(put("after-restart", "x"))
	waitAll()
}

func TestSnapshotRestoresIntoAnotherMachine(t *testing.T) {
	source := openMachine(t, t.TempDir())
	defer source.Close()
	var entries []raft.Entry
	for index := range 50 {
		entries = append(entries, raft.Entry{Index: uint64(index + 1), Term: 1, Data: put(fmt.Sprint("k", index), fmt.Sprint("v", index)).Encode()})
	}
	source.Apply(entries)
	data, index, err := source.Snapshot()
	if err != nil || index != 50 {
		t.Fatalf("Snapshot = %d bytes, index %d, %v; want index 50", len(data), index, err)
	}

	target := openMachine(t, filepath.Join(t.TempDir(), "db"))
	defer target.Close()
	target.Apply([]raft.Entry{{Index: 1, Term: 1, Data: put("old", "gone").Encode()}})
	if err := target.Restore(data); err != nil {
		t.Fatal(err)
	}
	if target.Applied() != 50 {
		t.Fatalf("Applied after Restore = %d, want 50", target.Applied())
	}
	if _, ok, _ := target.Get([]byte("old")); ok {
		t.Fatal("data from before the restore survived it")
	}
	for index := range 50 {
		if value, ok, _ := target.Get(fmt.Appendf(nil, "k%d", index)); !ok || string(value) != fmt.Sprint("v", index) {
			t.Fatalf("Get(k%d) after Restore = %q, %v", index, value, ok)
		}
	}
	// The restored machine keeps working.
	if err := target.Apply([]raft.Entry{{Index: 51, Term: 2, Data: put("new", "x").Encode()}}); err != nil || target.Applied() != 51 {
		t.Fatalf("Apply after Restore: %v, applied %d", err, target.Applied())
	}
}

func TestOpenDiscardsAHalfRestoredDatabase(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	machine := openMachine(t, dir)
	machine.Apply([]raft.Entry{{Index: 1, Term: 1, Data: put("k", "v").Encode()}})
	machine.Close()
	// A crash in the middle of Restore leaves the marker behind.
	if err := os.WriteFile(dir+".restoring", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	machine = openMachine(t, dir)
	defer machine.Close()
	if machine.Applied() != 0 {
		t.Fatalf("Applied = %d after a crashed restore, want 0 (the runtime restores from its snapshot file)", machine.Applied())
	}
}

func TestRestoreRejectsPathsOutsideTheDatabase(t *testing.T) {
	var buf bytes.Buffer
	writer := tar.NewWriter(&buf)
	writer.WriteHeader(&tar.Header{Name: "../escape", Mode: 0o644, Size: 1, Typeflag: tar.TypeReg})
	writer.Write([]byte("x"))
	writer.Close()
	if err := untar(buf.Bytes(), t.TempDir()); err == nil {
		t.Fatal("untar accepted a path outside the target directory")
	}
}

func TestSplitMovesTheUpperHalfAndRejectsLateWrites(t *testing.T) {
	parent := openMachine(t, t.TempDir())
	defer parent.Close()
	var entries []raft.Entry
	for index, key := range []string{"a", "c", "m", "p", "z"} {
		entries = append(entries, raft.Entry{Index: uint64(index + 1), Term: 1, Data: put(key, key+"!").Encode()})
	}
	parent.Apply(entries)

	var seeded *Machine
	committed := uint64(0)
	parent.SetSplitHooks(SplitHooks{
		Prepare: func(p *Machine, child uint64, peers []raft.NodeID, key, end []byte) error {
			seeded = openMachine(t, t.TempDir())
			return seeded.SeedFrom(p, key, end, 1)
		},
		Committed: func(child uint64, peers []raft.NodeID) { committed = child },
	})
	split := Command{Ops: []Op{{Key: []byte("m"), Split: &Split{Child: 7, Peers: []raft.NodeID{1, 2, 3}}}}}
	// A late write to a key that moved, ordered after the split.
	late := put("q", "late")
	if err := parent.Apply([]raft.Entry{{Index: 6, Term: 1, Data: split.Encode()}, {Index: 7, Term: 1, Data: late.Encode()}}); err != nil {
		t.Fatal(err)
	}
	defer seeded.Close()
	if committed != 7 || parent.Applied() != 7 {
		t.Fatalf("committed child %d, applied %d; want child 7, applied 7", committed, parent.Applied())
	}
	start, end := parent.Range()
	if len(start) != 0 || string(end) != "m" {
		t.Fatalf("parent range = [%q, %q), want [\"\", \"m\")", start, end)
	}
	for _, key := range []string{"m", "p", "z"} {
		if _, ok, _ := parent.Get([]byte(key)); ok {
			t.Fatalf("parent still has %q after the split", key)
		}
		if value, ok, _ := seeded.Get([]byte(key)); !ok || string(value) != key+"!" {
			t.Fatalf("child Get(%q) = %q, %v", key, value, ok)
		}
	}
	if _, ok, _ := seeded.Get([]byte("a")); ok {
		t.Fatal("child got a key below the split point")
	}
	if !parent.Rejected(7) {
		t.Fatal("the write to a moved key was not reported as rejected")
	}
	if child, key, _ := parent.LastSplit(); child != 7 || string(key) != "m" {
		t.Fatalf("LastSplit = %d, %q", child, key)
	}
	if seeded.Applied() != 1 {
		t.Fatalf("child applied = %d, want 1 (its seed snapshot index)", seeded.Applied())
	}
}

func TestRangeSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	machine := openMachine(t, dir)
	machine.SetSplitHooks(SplitHooks{Prepare: func(*Machine, uint64, []raft.NodeID, []byte, []byte) error { return nil }})
	machine.Apply([]raft.Entry{{Index: 1, Term: 1, Data: Command{Ops: []Op{{Key: []byte("k"), Split: &Split{Child: 2, Peers: []raft.NodeID{1}}}}}.Encode()}})
	machine.Close()
	machine = openMachine(t, dir)
	defer machine.Close()
	if _, end := machine.Range(); string(end) != "k" || machine.InRange([]byte("k")) || !machine.InRange([]byte("j")) {
		t.Fatalf("range after reopen ends at %q", end)
	}
}

func TestStatsFindsTheMiddleKey(t *testing.T) {
	machine := openMachine(t, t.TempDir())
	defer machine.Close()
	var entries []raft.Entry
	for index := range 10 {
		entries = append(entries, raft.Entry{Index: uint64(index + 1), Term: 1, Data: put(fmt.Sprintf("k%02d", index), "v").Encode()})
	}
	machine.Apply(entries)
	keys, middle, err := machine.Stats()
	if err != nil || keys != 10 || string(middle) != "k05" {
		t.Fatalf("Stats = %d, %q, %v; want 10, k05", keys, middle, err)
	}
}

func TestSplitCommandRoundTrip(t *testing.T) {
	command := Command{Ops: []Op{{Key: []byte("m"), Split: &Split{Child: 9, Peers: []raft.NodeID{1, 4}}}}}
	got, err := DecodeCommand(command.Encode())
	if err != nil || !reflect.DeepEqual(got, command) {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
}
