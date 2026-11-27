package cluster

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"lsm/internal/raft"
	"lsm/internal/tlsutil"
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
	splitKeys     int
	tls           map[raft.NodeID]*tlsutil.Configs
	password      string
	advertised    map[raft.NodeID]string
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
		SnapshotEvery: c.snapshotEvery, SplitKeys: c.splitKeys, TLS: c.tls[id], Password: c.password, AdvertisedClientAddrs: c.advertised,
		Logf: testLogf(c.t)})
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

// leader returns the node leading shard 1 (the first data shard), waiting
// for the shard map and the shard's election.
func (c *testCluster) leader() raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for id, node := range c.nodes {
			if g := node.Shard(1); g != nil && g.Status().State == raft.Leader {
				return id
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader for shard 1")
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
	for c.nodes[lagging].Shard(1) == nil || c.nodes[lagging].Shard(1).Status().Applied < c.nodes[leader].Shard(1).Status().Commit {
		if time.Now().After(deadline) {
			t.Fatal("lagging node did not catch up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if c.nodes[lagging].Shard(1).Status().SnapshotIndex == 0 {
		t.Fatal("lagging node caught up without a snapshot")
	}
	// Its own engine holds every write, restored from the snapshot.
	for index := range 100 {
		value, ok, err := c.nodes[lagging].group(1).machine.Get(fmt.Appendf(nil, "k%d", index))
		if err != nil || !ok || string(value) != fmt.Sprint("v", index) {
			t.Fatalf("caught-up node: Get(k%d) = %q, %v, %v", index, value, ok, err)
		}
	}
}

func TestAddAndRemoveNodesOverRESP(t *testing.T) {
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}}
	for id := raft.NodeID(1); id <= 4; id++ {
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
	}
	start := func(id raft.NodeID, join bool, raftAddrs, clientAddrs map[raft.NodeID]string) {
		t.Helper()
		node, err := Start(Config{ID: id, RaftAddrs: raftAddrs, ClientAddrs: clientAddrs,
			RaftListen: c.raftAddrs[id], ClientListen: c.clientAddrs[id], Join: join,
			DataDir: filepath.Join(c.dir, fmt.Sprint(id)), TickInterval: 5 * time.Millisecond,
			Logf: func(string, ...any) {}})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = node
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	// The original cluster knows only nodes 1-3.
	original := func(m map[raft.NodeID]string) map[raft.NodeID]string {
		return map[raft.NodeID]string{1: m[1], 2: m[2], 3: m[3]}
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		start(id, false, original(c.raftAddrs), original(c.clientAddrs))
	}
	any := c.clientAddrs[1]
	if reply := doFollowingRedirects(t, any, "SET", "before", "join"); reply != "+OK" {
		t.Fatalf("SET = %q", reply)
	}
	// Node 4 starts outside the group and is added.
	start(4, true, c.raftAddrs, c.clientAddrs)
	if reply := doFollowingRedirects(t, any, "CLUSTER", "ADD", "4", c.raftAddrs[4], c.clientAddrs[4]); reply != "+OK" {
		t.Fatalf("CLUSTER ADD = %q", reply)
	}
	waitVoters := func(id raft.NodeID, want []raft.NodeID) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !slices.Equal(c.nodes[id].Raft().Status().Voters, want) {
			if time.Now().After(deadline) {
				t.Fatalf("node %d voters = %v, want %v", id, c.nodes[id].Raft().Status().Voters, want)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitVoters(4, []raft.NodeID{1, 2, 3, 4}) // promoted once caught up
	// Node 4 hosts no shard yet (rebalancing comes later), but it routes.
	if reply := doFollowingRedirects(t, c.clientAddrs[4], "GET", "before"); reply != "$join" {
		t.Fatalf("GET through the new node = %q", reply)
	}
	if reply := doFollowingRedirects(t, any, "CLUSTER", "MEMBERS"); !strings.Contains(reply, "4 voter "+c.clientAddrs[4]) &&
		!strings.Contains(reply, "4 leader "+c.clientAddrs[4]) {
		t.Fatalf("CLUSTER MEMBERS = %q, want node 4 listed with its address", reply)
	}

	// Remove node 1; the other three keep serving.
	if reply := doFollowingRedirects(t, c.clientAddrs[2], "CLUSTER", "REMOVE", "1"); reply != "+OK" {
		t.Fatalf("CLUSTER REMOVE = %q", reply)
	}
	waitVoters(4, []raft.NodeID{2, 3, 4})
	c.stop(1)
	if reply := doFollowingRedirects(t, c.clientAddrs[4], "SET", "after", "remove"); reply != "+OK" {
		t.Fatalf("SET after removing node 1 = %q", reply)
	}
	// Restart node 4 with flags that do not even mention it as a member:
	// its saved log and stored addresses say it is one.
	c.stop(4)
	start(4, true, c.raftAddrs, c.clientAddrs)
	waitVoters(4, []raft.NodeID{2, 3, 4})
	if reply := doFollowingRedirects(t, c.clientAddrs[4], "GET", "after"); reply != "$remove" {
		t.Fatalf("GET after restarting the new node = %q", reply)
	}
}

func TestShardOnThreeOfFiveNodesIsReachableFromAll(t *testing.T) {
	c := newTestCluster(t, 5)
	c.leader()
	var hosts, others []raft.NodeID
	for _, id := range c.ids {
		if c.nodes[id].Shard(1) != nil {
			hosts = append(hosts, id)
		} else {
			others = append(others, id)
		}
	}
	if len(hosts) != 3 {
		t.Fatalf("shard 1 is hosted on %v, want 3 replicas", hosts)
	}
	shards := doFollowingRedirects(t, c.clientAddrs[1], "SHARDS")
	if !strings.HasPrefix(shards, "$shard 1 [\"\", ∞) replicas ") {
		t.Fatalf("SHARDS = %q", shards)
	}
	// Every node, replica or not, serves every key (non-replicas redirect).
	for index, id := range c.ids {
		key := fmt.Sprint("key-", index)
		if reply := doFollowingRedirects(t, c.clientAddrs[id], "SET", key, "v"); reply != "+OK" {
			t.Fatalf("SET through node %d = %q", id, reply)
		}
	}
	for _, id := range others {
		for index := range c.ids {
			if reply := doFollowingRedirects(t, c.clientAddrs[id], "GET", fmt.Sprint("key-", index)); reply != "$v" {
				t.Fatalf("GET through non-replica node %d = %q", id, reply)
			}
		}
	}
	// Groups come back from disk after a restart of every node.
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	for _, id := range hosts {
		if c.nodes[id].Shard(1) == nil {
			t.Fatalf("node %d did not reopen shard 1 from disk", id)
		}
	}
	if reply := doFollowingRedirects(t, c.clientAddrs[others[0]], "GET", "key-0"); reply != "$v" {
		t.Fatalf("GET after restart = %q", reply)
	}
}

func TestFailedStartReturnsAnErrorAndReleasesItsPorts(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	raftAddr := freeAddr(t)
	config := Config{ID: 1, RaftAddrs: map[raft.NodeID]string{1: raftAddr},
		ClientAddrs: map[raft.NodeID]string{1: taken.Addr().String()},
		RaftListen:  raftAddr, ClientListen: taken.Addr().String(),
		DataDir: t.TempDir(), TickInterval: 5 * time.Millisecond, Logf: func(string, ...any) {}}
	if node, err := Start(config); err == nil {
		node.Stop()
		t.Fatal("Start succeeded although its client port is taken")
	}
	// The Raft port it opened before failing is free again.
	listener, err := net.Listen("tcp", raftAddr)
	if err != nil {
		t.Fatalf("the failed start kept its Raft port: %v", err)
	}
	listener.Close()
}

// testLogf returns the Logf for test nodes: silent, unless LSM_TEST_LOG is
// set (then node logs go to the test log, for debugging a failure).
func testLogf(t *testing.T) func(string, ...any) {
	if os.Getenv("LSM_TEST_LOG") == "" {
		return func(string, ...any) {}
	}
	return func(format string, args ...any) { t.Logf(format, args...) }
}
