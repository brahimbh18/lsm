package transport

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"lsm/internal/raft"
	"lsm/internal/raftnode"
)

func TestCodecRoundTrip(t *testing.T) {
	messages := []raft.Message{
		{Type: raft.MsgRequestVote, From: 1, To: 2, Term: 7, LastLogIndex: 40, LastLogTerm: 6},
		{Type: raft.MsgRequestVoteResponse, From: 2, To: 1, Term: 7, Granted: true},
		{Type: raft.MsgAppendEntries, From: 1, To: 3, Term: 7, PrevLogIndex: 39, PrevLogTerm: 6, Commit: 38,
			Entries: []raft.Entry{{Index: 40, Term: 7, Type: raft.EntryNoop}, {Index: 41, Term: 7, Data: []byte("SET a 1")}}},
		{Type: raft.MsgAppendEntriesResponse, From: 3, To: 1, Term: 7, Success: true, MatchIndex: 41, ReadSeq: 9},
		{Type: raft.MsgAppendEntriesResponse, From: 3, To: 1, Term: 7, PrevLogIndex: 39, ConflictTerm: 5, ConflictIndex: 30},
		{Type: raft.MsgSnapshot, From: 1, To: 2, Term: 8, Snapshot: &raft.Snapshot{Index: 500, Term: 7,
			Voters: []raft.NodeID{1, 2, 3}, Learners: []raft.NodeID{4}, Data: []byte("state machine")}},
	}
	for _, want := range messages {
		group, got, err := decodeMessage(encodeMessage(nil, 42, want))
		if err != nil || group != 42 || !reflect.DeepEqual(got, want) {
			t.Fatalf("round trip of %v: got group %d, %+v, %v", want, group, got, err)
		}
	}
}

func TestDecodeRejectsDamagedPayloads(t *testing.T) {
	payload := encodeMessage(nil, 1, raft.Message{Type: raft.MsgAppendEntries, From: 1, To: 2,
		Entries: []raft.Entry{{Index: 1, Term: 1, Data: []byte("data")}}})
	for cut := range len(payload) {
		if _, _, err := decodeMessage(payload[:cut]); err == nil {
			t.Fatalf("decoding the first %d of %d bytes succeeded", cut, len(payload))
		}
	}
	if _, _, err := decodeMessage(append(bytes.Clone(payload), 0)); err == nil {
		t.Fatal("decoding with a trailing byte succeeded")
	}
}

// inbox collects delivered messages.
type inbox struct {
	mu       sync.Mutex
	messages []raft.Message
	groups   []uint64
}

func (i *inbox) handle(group uint64, m raft.Message) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.messages = append(i.messages, m)
	i.groups = append(i.groups, group)
}

func (i *inbox) count() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.messages)
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func TestMessagesAreDeliveredInOrderWithTheirGroup(t *testing.T) {
	received := &inbox{}
	b, err := Start(Config{ListenAddr: "127.0.0.1:0", Handler: received.handle})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	a, err := Start(Config{ListenAddr: "127.0.0.1:0", Peers: map[raft.NodeID]string{2: b.Addr().String()},
		Handler: func(uint64, raft.Message) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	for index := range 100 {
		a.Send(uint64(index%3), []raft.Message{{Type: raft.MsgAppendEntries, From: 1, To: 2, Term: uint64(index)}})
	}
	waitFor(t, "100 messages", func() bool { return received.count() == 100 })
	received.mu.Lock()
	defer received.mu.Unlock()
	for index, m := range received.messages {
		if m.Term != uint64(index) || received.groups[index] != uint64(index%3) {
			t.Fatalf("message %d = term %d group %d: out of order or wrong group", index, m.Term, received.groups[index])
		}
	}
}

func TestSendNeverBlocksWhenPeerIsDown(t *testing.T) {
	a, err := Start(Config{ListenAddr: "127.0.0.1:0", QueueSize: 4,
		Peers:   map[raft.NodeID]string{2: freeAddr(t)}, // nobody listens there
		Handler: func(uint64, raft.Message) {}, Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	start := time.Now()
	for range 1000 {
		a.Send(0, []raft.Message{{Type: raft.MsgAppendEntries, From: 1, To: 2}})
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("1000 sends to a down peer took %v; Send must not block", elapsed)
	}
}

func TestReconnectsWhenPeerComesBack(t *testing.T) {
	addr := freeAddr(t)
	a, err := Start(Config{ListenAddr: "127.0.0.1:0", Peers: map[raft.NodeID]string{2: addr},
		Handler: func(uint64, raft.Message) {}, Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	send := func() { a.Send(0, []raft.Message{{Type: raft.MsgAppendEntries, From: 1, To: 2}}) }

	for round := range 2 {
		received := &inbox{}
		b, err := Start(Config{ListenAddr: addr, Handler: received.handle})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, fmt.Sprintf("delivery to the peer (start %d)", round+1), func() bool {
			send()
			return received.count() > 0
		})
		b.Close() // the peer goes away; a must redial when it returns
	}
}

// recorder is a minimal StateMachine for the cluster test.
type recorder struct {
	mu   sync.Mutex
	data []string
}

func (r *recorder) Apply(entries []raft.Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, entry := range entries {
		if entry.Type == raft.EntryNormal {
			r.data = append(r.data, string(entry.Data))
		}
	}
	return nil
}
func (r *recorder) Applied() uint64                   { return 0 }
func (r *recorder) Snapshot() ([]byte, uint64, error) { return nil, 0, nil }
func (r *recorder) Restore([]byte) error              { return nil }
func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.data)
}

// TestRaftClusterOverTCP runs three Raft nodes that talk only through real
// TCP transports on localhost.
func TestRaftClusterOverTCP(t *testing.T) {
	ids := []raft.NodeID{1, 2, 3}
	addrs := map[raft.NodeID]string{}
	for _, id := range ids {
		addrs[id] = freeAddr(t)
	}
	nodes := map[raft.NodeID]*raftnode.Node{}
	machines := map[raft.NodeID]*recorder{}
	var mu sync.Mutex
	dir := t.TempDir()
	for _, id := range ids {
		peers := map[raft.NodeID]string{}
		for other, addr := range addrs {
			if other != id {
				peers[other] = addr
			}
		}
		tr, err := Start(Config{ListenAddr: addrs[id], Peers: peers, Logf: func(string, ...any) {},
			Handler: func(group uint64, m raft.Message) {
				mu.Lock()
				node := nodes[m.To]
				mu.Unlock()
				if node != nil {
					node.Step(m)
				}
			}})
		if err != nil {
			t.Fatal(err)
		}
		defer tr.Close()
		machines[id] = &recorder{}
		node, err := raftnode.Start(raftnode.Config{ID: id, Peers: ids, Dir: filepath.Join(dir, fmt.Sprint(id)),
			TickInterval: 5 * time.Millisecond, Transport: tr.Group(0), StateMachine: machines[id]})
		if err != nil {
			t.Fatal(err)
		}
		defer node.Stop()
		mu.Lock()
		nodes[id] = node
		mu.Unlock()
	}

	var leader *raftnode.Node
	waitFor(t, "a leader", func() bool {
		for _, node := range nodes {
			if node.Status().State == raft.Leader {
				leader = node
				return true
			}
		}
		return false
	})
	for index := range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := leader.Propose(ctx, fmt.Appendf(nil, "cmd-%d", index))
		cancel()
		if err != nil {
			t.Fatalf("Propose: %v", err)
		}
	}
	waitFor(t, "all nodes to apply 10 commands", func() bool {
		for _, machine := range machines {
			if machine.count() != 10 {
				return false
			}
		}
		return true
	})
}
