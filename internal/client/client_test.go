package client_test

import (
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"lsm/internal/client"
	"lsm/internal/cluster"
	"lsm/internal/raft"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func TestClientFollowsRedirectsAndSurvivesFailover(t *testing.T) {
	raftAddrs, clientAddrs := map[raft.NodeID]string{}, map[raft.NodeID]string{}
	var seeds []string
	for id := raft.NodeID(1); id <= 3; id++ {
		raftAddrs[id], clientAddrs[id] = freeAddr(t), freeAddr(t)
		seeds = append(seeds, clientAddrs[id])
	}
	dir := t.TempDir()
	nodes := map[raft.NodeID]*cluster.Node{}
	for id := range raftAddrs {
		node, err := cluster.Start(cluster.Config{ID: id, RaftAddrs: raftAddrs, ClientAddrs: clientAddrs,
			RaftListen: raftAddrs[id], ClientListen: clientAddrs[id], DataDir: filepath.Join(dir, fmt.Sprint(id)),
			TickInterval: 5 * time.Millisecond, Logf: func(string, ...any) {}})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = node
	}
	defer func() {
		for _, node := range nodes {
			node.Stop()
		}
	}()

	c := client.New(seeds...)
	if err := c.Set("a", "1"); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := c.Get("a"); err != nil || !ok || value != "1" {
		t.Fatalf("Get(a) = %q, %v, %v", value, ok, err)
	}
	if _, ok, err := c.Get("missing"); err != nil || ok {
		t.Fatalf("Get(missing) = %v, %v; want not found", ok, err)
	}

	// Stop whichever node leads; the client finds the new leader.
	for id, node := range nodes {
		if node.Raft().Status().State == raft.Leader {
			node.Stop()
			delete(nodes, id)
			break
		}
	}
	if err := c.Set("b", "2"); err != nil {
		t.Fatalf("Set after failover: %v", err)
	}
	if n, err := c.Del("a"); err != nil || n != 1 {
		t.Fatalf("Del(a) = %d, %v; want 1", n, err)
	}
	for _, node := range nodes {
		fields, err := client.Status(node.ClientAddr())
		if err != nil || fields["role"] == "" || fields["term"] == "" {
			t.Fatalf("Status = %v, %v", fields, err)
		}
	}
}

func TestClientGivesUpWhenNothingAnswers(t *testing.T) {
	c := client.New(freeAddr(t))
	c.Timeout = 200 * time.Millisecond
	if err := c.Set("k", "v"); err != client.ErrUnavailable {
		t.Fatalf("Set with no server: err = %v, want %v", err, client.ErrUnavailable)
	}
}
