package shard

import (
	"testing"

	"lsm/internal/engine"
	"lsm/internal/kv"
	"lsm/internal/raft"
)

func TestFindAndValidate(t *testing.T) {
	m := Map{Shards: []Descriptor{
		{ID: 1, Start: []byte(""), End: []byte("g")},
		{ID: 2, Start: []byte("g"), End: []byte("p")},
		{ID: 3, Start: []byte("p"), End: nil},
	}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]uint64{"": 1, "a": 1, "f\xff": 1, "g": 2, "o": 2, "p": 3, "zzzz": 3} {
		if shard, ok := m.Find([]byte(key)); !ok || shard.ID != want {
			t.Errorf("Find(%q) = shard %d, %v; want %d", key, shard.ID, ok, want)
		}
	}
	gap := Map{Shards: []Descriptor{{ID: 1, End: []byte("g")}, {ID: 2, Start: []byte("h")}}}
	if gap.Validate() == nil {
		t.Fatal("a map with a gap validated")
	}
	if (Map{Shards: []Descriptor{{ID: 1, End: []byte("x")}}}).Validate() == nil {
		t.Fatal("a map not reaching the end validated")
	}
	if _, ok := (Map{}).Find([]byte("a")); ok {
		t.Fatal("Find in an empty map succeeded")
	}
}

func TestUpdateAndReadThroughTheMetaMachine(t *testing.T) {
	machine, err := kv.Open(t.TempDir(), engine.Options{SyncPolicy: engine.SyncPolicyNever})
	if err != nil {
		t.Fatal(err)
	}
	defer machine.Close()
	apply := func(command kv.Command, index uint64) {
		t.Helper()
		if err := machine.Apply([]raft.Entry{{Index: index, Term: 1, Data: command.Encode()}}); err != nil {
			t.Fatal(err)
		}
	}
	whole := Descriptor{ID: 1, Start: []byte{}, Replicas: []raft.NodeID{1, 2, 3}, Bootstrap: []raft.NodeID{1, 2, 3}}
	apply(Update([]Descriptor{whole}, nil, 2), 1)
	m, err := Read(machine)
	if err != nil || len(m.Shards) != 1 || m.NextID != 2 || m.Validate() != nil {
		t.Fatalf("Read = %+v, %v", m, err)
	}
	// A split: shard 1 shrinks, shard 2 takes the upper half.
	left, right := whole, Descriptor{ID: 2, Start: []byte("m"), Replicas: whole.Replicas, Bootstrap: whole.Replicas}
	left.End = []byte("m")
	apply(Update([]Descriptor{left, right}, nil, 3), 2)
	m, _ = Read(machine)
	if len(m.Shards) != 2 || m.NextID != 3 || m.Validate() != nil {
		t.Fatalf("after split: %+v", m)
	}
	if shard, _ := m.Find([]byte("x")); shard.ID != 2 {
		t.Fatalf("Find(x) = %d, want 2", shard.ID)
	}
	apply(Update(nil, []uint64{2}, 0), 3)
	if m, _ = Read(machine); len(m.Shards) != 1 || m.NextID != 3 {
		t.Fatalf("after removing shard 2: %+v", m)
	}
}
