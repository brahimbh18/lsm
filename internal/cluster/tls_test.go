package cluster

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"lsm/internal/client"
	"lsm/internal/raft"
	"lsm/internal/tlsutil"
)

func TestTLSAndPasswordProtectedCluster(t *testing.T) {
	ca, err := tlsutil.NewCA("test cluster", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	certDir := t.TempDir()
	c := &testCluster{t: t, raftAddrs: map[raft.NodeID]string{}, clientAddrs: map[raft.NodeID]string{},
		dir: t.TempDir(), nodes: map[raft.NodeID]*Node{}, splitKeys: 40,
		tls: map[raft.NodeID]*tlsutil.Configs{}, password: "s3cret"}
	var caFile string
	for id := raft.NodeID(1); id <= 3; id++ {
		c.ids = append(c.ids, id)
		c.raftAddrs[id], c.clientAddrs[id] = freeAddr(t), freeAddr(t)
		var certFile, keyFile string
		caFile, certFile, keyFile, err = tlsutil.WriteNode(certDir, ca, fmt.Sprint("node-", id),
			[]string{"127.0.0.1"}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if c.tls[id], err = tlsutil.Load(caFile, certFile, keyFile); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})

	clientTLS, err := tlsutil.ClientConfig(filepath.Join(certDir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	cl := c.client()
	cl.TLS, cl.Password = clientTLS, "s3cret"
	// Enough keys to split shards: the coordinator's SHARD INFO / SPLIT
	// requests between nodes must pass TLS and AUTH too.
	for index := range 150 {
		if err := cl.Set(fmt.Sprintf("key-%04d", index), fmt.Sprint("v", index)); err != nil {
			t.Fatalf("Set over TLS: %v", err)
		}
	}
	c.waitForShards(3, 20*time.Second)
	for index := range 150 {
		if value, ok, err := cl.Get(fmt.Sprintf("key-%04d", index)); err != nil || !ok || value != fmt.Sprint("v", index) {
			t.Fatalf("Get key-%04d over TLS = %q, %v, %v", index, value, ok, err)
		}
	}

	addr := c.clientAddrs[1]
	plain := client.New(addr)
	plain.Timeout = 300 * time.Millisecond
	if _, err := plain.Do("PING"); err == nil {
		t.Fatal("the client port answered a plaintext connection")
	}
	noPassword := client.New(addr)
	noPassword.TLS = clientTLS
	if _, err := noPassword.Do("GET", "key-0001"); !isError(err, "NOAUTH") {
		t.Fatalf("GET without AUTH: err = %v, want NOAUTH", err)
	}
	wrongPassword := client.New(addr)
	wrongPassword.TLS, wrongPassword.Password = clientTLS, "guess"
	if _, err := wrongPassword.Do("GET", "key-0001"); !isError(err, "WRONGPASS") {
		t.Fatalf("GET with a wrong password: err = %v, want WRONGPASS", err)
	}
}

func isError(err error, prefix string) bool {
	var reply client.Error
	return errors.As(err, &reply) && strings.HasPrefix(string(reply), prefix)
}
