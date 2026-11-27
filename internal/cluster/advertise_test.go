package cluster

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"lsm/internal/client"
	"lsm/internal/raft"
)

// proxy forwards TCP connections to target, standing in for the address
// clients outside the nodes' network use (a load balancer, a NodePort).
type proxy struct {
	listener net.Listener
	mu       sync.Mutex
	conns    []net.Conn
	blocked  bool // refuse (and count) connections instead of forwarding
	refused  int
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{listener: listener}
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.blocked {
				p.refused++
				p.mu.Unlock()
				in.Close()
				continue
			}
			p.mu.Unlock()
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			go func() { io.Copy(out, in); out.Close() }()
			go func() { io.Copy(in, out); in.Close() }()
		}
	}()
	t.Cleanup(p.close)
	return p
}

func (p *proxy) addr() string { return p.listener.Addr().String() }

// block makes the proxy refuse new connections (counting them) and drops
// the ones it forwards.
func (p *proxy) block() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = true
	for _, conn := range p.conns {
		conn.Close()
	}
}

func (p *proxy) refusedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refused
}

func (p *proxy) close() {
	p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		conn.Close()
	}
}

// movedTargets sends GET to every node on a fresh connection (after
// INTERNAL if internal) and returns the addresses of the MOVED replies.
func (c *testCluster) movedTargets(t *testing.T, internal bool) []string {
	t.Helper()
	var targets []string
	for _, id := range c.ids {
		conn, err := net.Dial("tcp", c.clientAddrs[id])
		if err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(conn)
		if internal {
			io.WriteString(conn, "*1\r\n$8\r\nINTERNAL\r\n")
			if line, _ := reader.ReadString('\n'); line != "+OK\r\n" {
				t.Fatalf("INTERNAL replied %q", line)
			}
		}
		io.WriteString(conn, "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
		line, err := reader.ReadString('\n')
		conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		if fields := strings.Fields(line); strings.HasPrefix(line, "-MOVED") && len(fields) == 3 {
			targets = append(targets, fields[2])
		}
	}
	return targets
}

func TestClientsAreRedirectedToAdvertisedAddressesAndNodesToInternalOnes(t *testing.T) {
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}, splitKeys: 30, advertised: map[raft.NodeID]string{}}
	var proxies []*proxy
	var public, internal []string
	for id := raft.NodeID(1); id <= 3; id++ {
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
		p := startProxy(t, c.clientAddrs[id])
		proxies = append(proxies, p)
		c.advertised[id] = p.addr()
		public, internal = append(public, p.addr()), append(internal, c.clientAddrs[id])
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	c.leader()

	// Followers redirect clients to advertised addresses, nodes to internal ones.
	for _, check := range []struct {
		internal bool
		allowed  []string
	}{{false, public}, {true, internal}} {
		targets := c.movedTargets(t, check.internal)
		if len(targets) == 0 {
			t.Fatalf("internal=%v: no node redirected", check.internal)
		}
		for _, target := range targets {
			if !slices.Contains(check.allowed, target) {
				t.Fatalf("internal=%v: redirected to %s, want one of %v", check.internal, target, check.allowed)
			}
		}
	}

	// A client that only knows the advertised addresses works end to end.
	outside := client.New(public...)
	for index := range 20 {
		if err := outside.Set(fmt.Sprintf("out-%02d", index), "v"); err != nil {
			t.Fatalf("Set through advertised addresses: %v", err)
		}
	}
	if value, ok, err := outside.Get("out-07"); err != nil || !ok || value != "v" {
		t.Fatalf("Get through advertised addresses = %q, %v, %v", value, ok, err)
	}
	outside.Close()

	// With the advertised addresses refusing connections, an internal
	// client writes enough keys to split shards (the splits need the
	// coordinator's node-to-node requests). No node or internal client may
	// try an advertised address: clients recover from a dead redirect by
	// trying other nodes, which would hide a wrong one, so count attempts.
	for _, p := range proxies {
		p.block()
	}
	inside := client.New(internal...)
	inside.Internal = true
	defer inside.Close()
	for index := range 150 {
		if err := inside.Set(fmt.Sprintf("in-%04d", index), "v"); err != nil {
			t.Fatalf("Set with the advertised addresses down: %v", err)
		}
	}
	c.waitForShards(3, 20*time.Second)
	for _, p := range proxies {
		if n := p.refusedCount(); n != 0 {
			t.Fatalf("%d connections to an advertised address came from inside the cluster", n)
		}
	}
}
