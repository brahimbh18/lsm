// Package cluster assembles one complete replicated node: the LSM engine,
// the key-value state machine, the TCP transport, the Raft runtime, and the
// RESP server for clients.
//
//	clients ─RESP─► server ─► kv.Store ─► raftnode.Node ─► transport ─► peers
//	                                          │
//	                                          └─► kv.Machine ─► engine.DB
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"lsm/internal/engine"
	"lsm/internal/kv"
	"lsm/internal/raft"
	"lsm/internal/raftnode"
	"lsm/internal/server"
	"lsm/internal/transport"
)

// shutdownGrace bounds how long Stop waits for client commands to finish.
const shutdownGrace = 5 * time.Second

// Config describes one node of a cluster.
type Config struct {
	ID raft.NodeID
	// RaftAddrs maps every node (including this one) to the address other
	// nodes reach its Raft transport at.
	RaftAddrs map[raft.NodeID]string
	// ClientAddrs maps every node to the address clients reach it at; used
	// for MOVED redirects to the leader.
	ClientAddrs map[raft.NodeID]string
	// RaftListen and ClientListen are where this node listens. Empty means
	// ":<port>" taken from this node's entry in RaftAddrs / ClientAddrs.
	RaftListen   string
	ClientListen string
	// DataDir holds raft/ (the Raft log) and db/ (the LSM engine).
	DataDir      string
	TickInterval time.Duration
	// SnapshotEvery is how many applied entries trigger a snapshot and log
	// compaction (default raftnode.DefaultSnapshotEvery).
	SnapshotEvery uint64
	Logf          func(format string, args ...any)
}

// Node is a running cluster node.
type Node struct {
	config    Config
	machine   *kv.Machine
	transport *transport.Transport
	raft      *raftnode.Node
	listener  net.Listener
	server    *server.Server
	served    chan error
}

// Start opens and starts every part of the node.
func Start(config Config) (n *Node, err error) {
	if _, ok := config.RaftAddrs[config.ID]; !ok {
		return nil, fmt.Errorf("cluster: node %d has no Raft address", config.ID)
	}
	if _, ok := config.ClientAddrs[config.ID]; !ok {
		return nil, fmt.Errorf("cluster: node %d has no client address", config.ID)
	}
	if config.Logf == nil {
		config.Logf = log.Printf
	}
	if config.RaftListen == "" {
		config.RaftListen, err = listenAddr(config.RaftAddrs[config.ID])
		if err != nil {
			return nil, err
		}
	}
	if config.ClientListen == "" {
		config.ClientListen, err = listenAddr(config.ClientAddrs[config.ID])
		if err != nil {
			return nil, err
		}
	}
	n = &Node{config: config, served: make(chan error, 1)}
	defer func() {
		if err != nil {
			n.close()
		}
	}()

	// The engine needs no per-write fsync: the Raft log is fsynced and the
	// applied index is stored atomically with the data (see kv.Machine).
	n.machine, err = kv.Open(filepath.Join(config.DataDir, "db"), engine.Options{SyncPolicy: engine.SyncPolicyNever})
	if err != nil {
		return nil, err
	}

	var raftNode atomic.Pointer[raftnode.Node]
	peers := make(map[raft.NodeID]string)
	ids := make([]raft.NodeID, 0, len(config.RaftAddrs))
	for id, addr := range config.RaftAddrs {
		ids = append(ids, id)
		if id != config.ID {
			peers[id] = addr
		}
	}
	n.transport, err = transport.Start(transport.Config{
		ListenAddr: config.RaftListen, Peers: peers, Logf: config.Logf,
		Handler: func(group uint64, m raft.Message) {
			if node := raftNode.Load(); node != nil && group == 0 {
				node.Step(m)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	n.raft, err = raftnode.Start(raftnode.Config{
		ID: config.ID, Peers: ids, Dir: filepath.Join(config.DataDir, "raft"),
		TickInterval: config.TickInterval, Transport: n.transport.Group(0), StateMachine: n.machine,
		SnapshotEvery: config.SnapshotEvery,
	})
	if err != nil {
		return nil, err
	}
	raftNode.Store(n.raft)

	n.listener, err = net.Listen("tcp", config.ClientListen)
	if err != nil {
		return nil, err
	}
	n.server = server.New(kv.NewStore(n.raft, n.machine, config.ClientAddrs), server.DefaultConfig)
	go func() { n.served <- n.server.Serve(n.listener) }()
	return n, nil
}

// ClientAddr is the address the RESP server listens on.
func (n *Node) ClientAddr() string {
	return n.listener.Addr().String()
}

// Raft returns the node's Raft runtime (for status and tests).
func (n *Node) Raft() *raftnode.Node {
	return n.raft
}

// Stop stops accepting clients, then stops Raft, the transport, and the
// engine, in that order.
func (n *Node) Stop() error {
	return n.close()
}

func (n *Node) close() error {
	var errs []error
	if n.listener != nil {
		// Let in-flight client commands finish (they need Raft running).
		ctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
		if n.server != nil {
			_ = n.server.Shutdown(ctx)
		} else {
			_ = n.listener.Close()
		}
		cancel()
		if n.server != nil {
			if err := <-n.served; err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
	}
	if n.raft != nil {
		errs = append(errs, n.raft.Stop())
	}
	if n.transport != nil {
		errs = append(errs, n.transport.Close())
	}
	if n.machine != nil {
		errs = append(errs, n.machine.Close())
	}
	return errors.Join(errs...)
}

// listenAddr turns an advertised "host:port" into ":port".
func listenAddr(advertised string) (string, error) {
	_, port, err := net.SplitHostPort(advertised)
	if err != nil {
		return "", fmt.Errorf("cluster: address %q: %w", advertised, err)
	}
	return ":" + port, nil
}

// ParseAddrs parses "1=host:port,2=host:port" into a map.
func ParseAddrs(text string) (map[raft.NodeID]string, error) {
	addrs := make(map[raft.NodeID]string)
	for _, part := range strings.Split(text, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		idText, addr, ok := strings.Cut(part, "=")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok || err != nil || id == 0 {
			return nil, fmt.Errorf("cluster: %q is not id=host:port with a positive id", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("cluster: %q: %w", part, err)
		}
		if _, dup := addrs[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("cluster: node %d listed twice", id)
		}
		addrs[raft.NodeID(id)] = addr
	}
	return addrs, nil
}
