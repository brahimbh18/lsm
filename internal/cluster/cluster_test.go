package cluster

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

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

type testCluster struct {
	t             *testing.T
	ids           []raft.NodeID
	raftAddrs     map[raft.NodeID]string
	clientAddrs   map[raft.NodeID]string
	dir           string
	nodes         map[raft.NodeID]*Node
	snapshotEvery uint64
}

func newTestCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}}
	for index := range size {
		id := raft.NodeID(index + 1)
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id raft.NodeID) {
	c.t.Helper()
	node, err := Start(Config{ID: id, RaftAddrs: c.raftAddrs, ClientAddrs: c.clientAddrs,
		RaftListen: c.raftAddrs[id], ClientListen: c.clientAddrs[id],
		DataDir: filepath.Join(c.dir, fmt.Sprint(id)), TickInterval: 5 * time.Millisecond,
		SnapshotEvery: c.snapshotEvery, Logf: func(string, ...any) {}})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = node
}

func (c *testCluster) stop(id raft.NodeID) {
	if err := c.nodes[id].Stop(); err != nil {
		c.t.Errorf("stop node %d: %v", id, err)
	}
	delete(c.nodes, id)
}

func (c *testCluster) leader() raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, node := range c.nodes {
			if node.Raft().Status().State == raft.Leader {
				return id
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return raft.None
}

// do sends one command over a fresh RESP connection and returns the reply
// as text: "+OK", "-MOVED 0 addr", "$value", "$nil", ":1".
func do(t *testing.T, addr string, args ...string) string {
	t.Helper()
	reply, err := tryDo(addr, args...)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func tryDo(addr string, args ...string) (string, error) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var request strings.Builder
	fmt.Fprintf(&request, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&request, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := conn.Write([]byte(request.String())); err != nil {
		return "", err
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimRight(line, "\r\n")
	if line[0] != '$' {
		return line, nil
	}
	length, _ := strconv.Atoi(line[1:])
	if length < 0 {
		return "$nil", nil
	}
	data := make([]byte, length+2)
	if _, err := io.ReadFull(reader, data); err != nil {
		return "", err
	}
	return "$" + string(data[:length]), nil
}

// doFollowingRedirects behaves like a cluster-aware client: it follows
// MOVED replies, and on TRYAGAIN or an unreachable node (for example a
// redirect to a leader that just died) it waits and starts over from the
// node it was given.
func doFollowingRedirects(t *testing.T, start string, args ...string) string {
	t.Helper()
	addr := start
	for range 100 {
		reply, err := tryDo(addr, args...)
		if err != nil {
			addr = start
			time.Sleep(20 * time.Millisecond)
			continue
		}
		switch {
		case strings.HasPrefix(reply, "-MOVED "):
			addr = strings.Fields(reply)[2]
		case strings.HasPrefix(reply, "-TRYAGAIN"):
			time.Sleep(20 * time.Millisecond)
		default:
			return reply
		}
	}
	t.Fatalf("%v: too many redirects", args)
	return ""
}

func TestParseAddrs(t *testing.T) {
	addrs, err := ParseAddrs("1=10.0.0.1:7001, 2=10.0.0.2:7001,4=host:7")
	if err != nil || len(addrs) != 3 || addrs[4] != "host:7" {
		t.Fatalf("ParseAddrs = %v, %v", addrs, err)
	}
	for _, bad := range []string{"1", "x=a:1", "0=a:1", "1=nohostport", "1=a:1,1=b:2"} {
		if _, err := ParseAddrs(bad); err == nil {
			t.Errorf("ParseAddrs(%q) succeeded", bad)
		}
	}
}

func TestClientsAreRedirectedToTheLeader(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.leader()
	follower := raft.NodeID(1)
	if follower == leader {
		follower = 2
	}
	want := "-MOVED 0 " + c.clientAddrs[leader]
	for _, args := range [][]string{{"SET", "k", "v"}, {"GET", "k"}} {
		if reply := do(t, c.clientAddrs[follower], args...); reply != want {
			t.Fatalf("%v on a follower = %q, want %q", args, reply, want)
		}
	}
	if reply := do(t, c.clientAddrs[leader], "SET", "k", "v"); reply != "+OK" {
		t.Fatalf("SET on the leader = %q", reply)
	}
	if reply := do(t, c.clientAddrs[leader], "GET", "k"); reply != "$v" {
		t.Fatalf("GET on the leader = %q", reply)
	}
	if reply := do(t, c.clientAddrs[leader], "GET", "\x00raft/applied"); !strings.HasPrefix(reply, "-ERR") {
		t.Fatalf("GET of a reserved key = %q, want an error", reply)
	}
}

func TestWritesSurviveLeaderFailureAndFullRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	any := c.clientAddrs[c.ids[0]]
	for index := range 20 {
		if reply := doFollowingRedirects(t, any, "SET", fmt.Sprint("key", index), fmt.Sprint("value", index)); reply != "+OK" {
			t.Fatalf("SET = %q", reply)
		}
	}
	// Kill the leader; the rest keep serving, and have every write.
	old := c.leader()
	c.stop(old)
	var alive raft.NodeID
	for id := range c.nodes {
		alive = id
	}
	if reply := doFollowingRedirects(t, c.clientAddrs[alive], "SET", "after", "failover"); reply != "+OK" {
		t.Fatalf("SET after failover = %q", reply)
	}
	for index := range 20 {
		if reply := doFollowingRedirects(t, c.clientAddrs[alive], "GET", fmt.Sprint("key", index)); reply != fmt.Sprint("$value", index) {
			t.Fatalf("GET key%d after failover = %q", index, reply)
		}
	}
	// Restart everything from disk.
	for id := range c.nodes {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	if reply := doFollowingRedirects(t, any, "GET", "after"); reply != "$failover" {
		t.Fatalf("GET after full restart = %q", reply)
	}
	if reply := doFollowingRedirects(t, any, "DEL", "after"); reply != ":1" {
		t.Fatalf("DEL = %q", reply)
	}
	if reply := doFollowingRedirects(t, any, "GET", "after"); reply != "$nil" {
		t.Fatalf("GET after DEL = %q", reply)
	}
}

func TestFourNodeClusterToleratesOneFailure(t *testing.T) {
	c := newTestCluster(t, 4)
	c.stop(c.leader())
	var alive raft.NodeID
	for id := range c.nodes {
		alive = id
	}
	if reply := doFollowingRedirects(t, c.clientAddrs[alive], "SET", "k", "with 3 of 4"); reply != "+OK" {
		t.Fatalf("SET with 3 of 4 nodes = %q", reply)
	}
}

func TestLaggingNodeCatchesUpFromASnapshotOverRESP(t *testing.T) {
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}, snapshotEvery: 20}
	for id := raft.NodeID(1); id <= 3; id++ {
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	leader := c.leader()
	lagging := raft.NodeID(1)
	if lagging == leader {
		lagging = 2
	}
	c.stop(lagging)
	for index := range 100 {
		if reply := doFollowingRedirects(t, c.clientAddrs[leader], "SET", fmt.Sprint("k", index), fmt.Sprint("v", index)); reply != "+OK" {
			t.Fatalf("SET = %q", reply)
		}
	}
	c.start(lagging)
	deadline := time.Now().Add(5 * time.Second)
	for c.nodes[lagging].Raft().Status().Applied < c.nodes[leader].Raft().Status().Commit {
		if time.Now().After(deadline) {
			t.Fatalf("lagging node did not catch up: %+v", c.nodes[lagging].Raft().Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if c.nodes[lagging].Raft().Status().SnapshotIndex == 0 {
		t.Fatal("lagging node caught up without a snapshot")
	}
	// Its own engine holds every write, restored from the snapshot.
	for index := range 100 {
		value, ok, err := c.nodes[lagging].machine.Get(fmt.Appendf(nil, "k%d", index))
		if err != nil || !ok || string(value) != fmt.Sprint("v", index) {
			t.Fatalf("caught-up node: Get(k%d) = %q, %v, %v", index, value, ok, err)
		}
	}
}
