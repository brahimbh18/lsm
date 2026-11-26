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
	"maps"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	// Join starts this node outside the group: it waits, without starting
	// elections, until a member runs CLUSTER ADD for it. RaftAddrs and
	// ClientAddrs must still list it and at least the current members.
	Join bool
	Logf func(format string, args ...any)
}

// Node is a running cluster node.
type Node struct {
	config Config
	// addrs is the live address book: the flags, then the addresses stored
	// by membership changes, updated as changes are saved and applied.
	addrs     *addressBook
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

	n.addrs = newAddressBook(config.RaftAddrs, config.ClientAddrs)
	stored, err := n.machine.Members()
	if err != nil {
		return nil, err
	}
	for id, context := range stored {
		if raftAddr, clientAddr, ok := kv.ParseMemberContext(context); ok {
			n.addrs.set(id, raftAddr, clientAddr)
		}
	}

	var raftNode atomic.Pointer[raftnode.Node]
	peers := make(map[raft.NodeID]string)
	for id, addr := range n.addrs.raftAddrs() {
		if id != config.ID {
			peers[id] = addr
		}
	}
	// The initial voters: every listed node, or (joining) every listed node
	// but this one. After a restart the members saved in the Raft log and
	// snapshot take precedence.
	var ids []raft.NodeID
	for id := range config.RaftAddrs {
		if !config.Join || id != config.ID {
			ids = append(ids, id)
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
		OnConfChange: func(change raft.ConfChange, committed bool) {
			switch {
			case change.Type == raft.ConfRemove && committed:
				if change.Node != config.ID {
					n.transport.RemovePeer(change.Node)
					n.addrs.remove(change.Node)
				}
			case change.Type != raft.ConfRemove:
				// Reachable as soon as the change is in the log: the leader
				// replicates to a new learner before the change commits.
				if raftAddr, clientAddr, ok := kv.ParseMemberContext(change.Context); ok {
					n.addrs.set(change.Node, raftAddr, clientAddr)
					if change.Node != config.ID {
						n.transport.SetPeer(change.Node, raftAddr)
					}
				}
			}
		},
	})
	if err != nil {
		return nil, err
	}
	raftNode.Store(n.raft)

	n.listener, err = net.Listen("tcp", config.ClientListen)
	if err != nil {
		return nil, err
	}
	n.server = server.New(kv.NewStore(n.raft, n.machine, n.addrs.clientAddr), server.DefaultConfig)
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

// addressBook maps node IDs to their Raft and client addresses. It is
// updated from the Raft loop and read by client goroutines.
type addressBook struct {
	mu      sync.RWMutex
	raft    map[raft.NodeID]string
	clients map[raft.NodeID]string
}

func newAddressBook(raftAddrs, clientAddrs map[raft.NodeID]string) *addressBook {
	return &addressBook{raft: maps.Clone(raftAddrs), clients: maps.Clone(clientAddrs)}
}

func (b *addressBook) set(id raft.NodeID, raftAddr, clientAddr string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.raft[id], b.clients[id] = raftAddr, clientAddr
}

func (b *addressBook) remove(id raft.NodeID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.raft, id)
	delete(b.clients, id)
}

func (b *addressBook) clientAddr(id raft.NodeID) (string, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	addr, ok := b.clients[id]
	return addr, ok
}

func (b *addressBook) raftAddrs() map[raft.NodeID]string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return maps.Clone(b.raft)
}
