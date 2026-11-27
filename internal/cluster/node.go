// Package cluster assembles one complete node of a sharded, replicated
// cluster. A node hosts several Raft groups over one transport:
//
//   - the meta group (group 0), on every node: the shard map and the node
//     list (its members);
//
//   - one data group per shard this node holds a replica of, each with its
//     own Raft log and LSM engine under <data-dir>/groups/<id>.
//
//     clients ─RESP─► server ─► router ─► shard's kv.Store ─► raftnode.Node ─► transport ─► peers
//     │
//     └─► kv.Machine ─► engine.DB
package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"lsm/internal/client"
	"lsm/internal/kv"
	"lsm/internal/raft"
	"lsm/internal/raftnode"
	"lsm/internal/server"
	"lsm/internal/shard"
	"lsm/internal/tlsutil"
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
	// ClientAddrs maps every node to the address of its client port as
	// reachable from the other nodes (they send each other admin requests
	// there). Clients are redirected to it too, unless AdvertisedClientAddrs
	// lists the node.
	ClientAddrs map[raft.NodeID]string
	// AdvertisedClientAddrs optionally maps nodes to the address clients
	// outside the nodes' network reach them at (a load balancer, a NodePort,
	// a port-forward). Clients are redirected there; nodes keep using
	// ClientAddrs among themselves.
	AdvertisedClientAddrs map[raft.NodeID]string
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
	// Replicas is how many replicas each shard gets (default
	// DefaultReplicas, fewer if the cluster has fewer nodes).
	Replicas int
	// SplitKeys is the key count at which a shard splits in two (0: never).
	SplitKeys int
	// TLS, if set, encrypts all traffic: mutual TLS between nodes (Raft
	// and internal admin requests) and TLS on the client port. Every node
	// of a cluster must use certificates of the same CA.
	TLS *tlsutil.Configs
	// Password, if set, is required from clients (AUTH) and used by nodes
	// for requests to each other's client ports.
	Password string
	Logf     func(format string, args ...any)
}

// metaGroup is the Raft group holding the shard map and the node list.
const metaGroup = shard.MetaGroup

// DefaultReplicas is how many replicas each shard gets (fewer if the
// cluster has fewer nodes).
const DefaultReplicas = 3

// Node is a running cluster node.
type Node struct {
	config Config
	// addrs is the live address book: the flags, then the addresses stored
	// by membership changes, updated as changes are saved and applied.
	addrs     *addressBook
	transport *transport.Transport
	meta      *group
	listener  net.Listener
	server    *server.Server
	served    chan error

	groupsMu sync.RWMutex
	groups   map[uint64]*group // data groups hosted here
	seeding  map[uint64]bool   // split children being seeded (not startable)
	peers    *client.Client    // base client for requests to other nodes' client ports

	mapMu      sync.Mutex
	cachedMap  shard.Map
	mapApplied uint64
	mapLoaded  bool

	stop       chan struct{}
	background sync.WaitGroup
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
	if config.Replicas <= 0 {
		config.Replicas = DefaultReplicas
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
	n = &Node{config: config, served: make(chan error, 1), groups: make(map[uint64]*group),
		seeding: make(map[uint64]bool), stop: make(chan struct{}), peers: client.New()}
	if config.TLS != nil {
		n.peers.TLS = config.TLS.Dial
	}
	n.peers.Password = config.Password
	n.peers.Internal = true
	// Failed starts release what they opened. The node is captured here:
	// "return nil, err" sets the named result n to nil before this runs.
	created := n
	defer func() {
		if err != nil {
			created.close()
		}
	}()
	n.addrs = newAddressBook(config.RaftAddrs, config.ClientAddrs, config.AdvertisedClientAddrs)

	peers := make(map[raft.NodeID]string)
	for id, addr := range config.RaftAddrs {
		if id != config.ID {
			peers[id] = addr
		}
	}
	transportConfig := transport.Config{ListenAddr: config.RaftListen, Peers: peers, Logf: config.Logf, Handler: n.deliver}
	if config.TLS != nil {
		transportConfig.ServerTLS, transportConfig.ClientTLS = config.TLS.Peer, config.TLS.Dial
	}
	n.transport, err = transport.Start(transportConfig)
	if err != nil {
		return nil, err
	}

	// The meta group's initial voters: every listed node, or (joining)
	// every listed node but this one. After a restart the members saved in
	// its Raft log and snapshot take precedence.
	var bootstrap []raft.NodeID
	for id := range config.RaftAddrs {
		if !config.Join || id != config.ID {
			bootstrap = append(bootstrap, id)
		}
	}
	n.meta, err = n.openGroup(metaGroup, bootstrap, n.onMetaConfChange)
	if err != nil {
		return nil, err
	}
	stored, err := n.meta.machine.Members()
	if err != nil {
		return nil, err
	}
	for id, context := range stored {
		if raftAddr, clientAddr, publicAddr, ok := kv.ParseMemberContext(context); ok {
			n.addrs.set(id, raftAddr, clientAddr, publicAddr)
			if id != config.ID {
				n.transport.SetPeer(id, raftAddr)
			}
		}
	}
	if err := n.openGroupsOnDisk(); err != nil {
		return nil, err
	}

	n.listener, err = net.Listen("tcp", config.ClientListen)
	if err != nil {
		return nil, err
	}
	if config.TLS != nil {
		n.listener = tls.NewListener(n.listener, config.TLS.Public)
	}
	serverConfig := server.DefaultConfig
	serverConfig.Password = config.Password
	n.server = server.New(router{n: n}, serverConfig)
	go func() { n.served <- n.server.Serve(n.listener) }()
	n.background.Add(2)
	go n.manageReplicas()
	go n.coordinate()
	return n, nil
}

// onMetaConfChange adds the addresses of nodes joining the node list (the
// meta group's members) to the transport and the address book. A node that
// leaves keeps its addresses: it is still a replica of data shards until
// the rebalancer has moved them away, and every group shares the transport,
// so cutting it off would stall those shards (and with them the
// rebalancing that drains it). Sending to it after it shut down just fails.
func (n *Node) onMetaConfChange(change raft.ConfChange, committed bool) {
	switch {
	case change.Type != raft.ConfRemove:
		// Reachable as soon as the change is in the log: the leader
		// replicates to a new learner before the change commits.
		if raftAddr, clientAddr, publicAddr, ok := kv.ParseMemberContext(change.Context); ok {
			n.addrs.set(change.Node, raftAddr, clientAddr, publicAddr)
			if change.Node != n.config.ID {
				n.transport.SetPeer(change.Node, raftAddr)
			}
		}
	}
}

// deliver hands an incoming message to its group's replica here. A message
// for a shard this node should host but has not started yet starts it.
func (n *Node) deliver(groupID uint64, m raft.Message) {
	if groupID == metaGroup {
		if n.meta != nil {
			n.meta.node.Step(m)
		}
		return
	}
	g := n.group(groupID)
	if g == nil && n.meta != nil {
		if m, err := n.shardMap(); err == nil {
			if descriptor, ok := m.Get(groupID); ok && slices.Contains(descriptor.Replicas, n.config.ID) {
				g, _ = n.startGroup(groupID, descriptor.Bootstrap)
			}
		}
	}
	if g != nil {
		g.node.Step(m)
	}
}

// group returns the data group with the given ID, if hosted here.
func (n *Node) group(id uint64) *group {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	return n.groups[id]
}

// hostedGroups lists the data groups hosted here, by ID.
func (n *Node) hostedGroups() []*group {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	groups := make([]*group, 0, len(n.groups))
	for _, g := range n.groups {
		groups = append(groups, g)
	}
	slices.SortFunc(groups, func(a, b *group) int { return int(a.id) - int(b.id) })
	return groups
}

// ClientAddr is the address the RESP server listens on.
func (n *Node) ClientAddr() string {
	return n.listener.Addr().String()
}

// Raft returns the node's meta-group Raft runtime (for status and tests).
func (n *Node) Raft() *raftnode.Node {
	return n.meta.node
}

// Shard returns this node's replica of a data shard, or nil.
func (n *Node) Shard(id uint64) *raftnode.Node {
	if g := n.group(id); g != nil {
		return g.node
	}
	return nil
}

// Stop stops accepting clients, then the background loops, every group,
// and the transport, in that order.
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
	close(n.stop)
	n.background.Wait()
	n.peers.Close()
	for _, g := range n.hostedGroups() {
		errs = append(errs, g.close())
	}
	if n.meta != nil {
		errs = append(errs, n.meta.close())
	}
	if n.transport != nil {
		errs = append(errs, n.transport.Close())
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
	public  map[raft.NodeID]string // advertised to clients; missing: clients
}

func newAddressBook(raftAddrs, clientAddrs, publicAddrs map[raft.NodeID]string) *addressBook {
	public := maps.Clone(publicAddrs)
	if public == nil {
		public = map[raft.NodeID]string{}
	}
	return &addressBook{raft: maps.Clone(raftAddrs), clients: maps.Clone(clientAddrs), public: public}
}

// set records a node's addresses. An empty publicAddr keeps a configured
// one (the flags win over a CLUSTER ADD that gave none).
func (b *addressBook) set(id raft.NodeID, raftAddr, clientAddr, publicAddr string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.raft[id], b.clients[id] = raftAddr, clientAddr
	if publicAddr != "" {
		b.public[id] = publicAddr
	}
}

func (b *addressBook) remove(id raft.NodeID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.raft, id)
	delete(b.clients, id)
	delete(b.public, id)
}

// publicAddr returns where clients outside the nodes' network reach a node.
func (b *addressBook) publicAddr(id raft.NodeID) (string, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if addr, ok := b.public[id]; ok {
		return addr, true
	}
	addr, ok := b.clients[id]
	return addr, ok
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

// newClient returns a client for requests to other nodes' client ports,
// with this node's TLS configuration and password. All share one pool of
// open connections, closed when the node stops.
func (n *Node) newClient(seeds ...string) *client.Client {
	return n.peers.WithSeeds(seeds...)
}

// Ready reports whether the node can serve clients, with the reason if
// not: it is a member of the cluster (not a joining node waiting for
// CLUSTER ADD), its meta group knows a leader that has a majority (so it
// is not cut off from the others), and the shard map exists. Meant for readiness probes:
// it does not check every shard, since a shard without a leader affects
// all nodes alike.
func (n *Node) Ready() (bool, string) {
	meta := n.meta.node.Status()
	switch {
	case !slices.Contains(meta.Voters, n.config.ID) && !slices.Contains(meta.Learners, n.config.ID):
		return false, "not a member of the cluster (waiting for CLUSTER ADD?)"
	case meta.Leader == raft.None:
		return false, "no meta group leader known (election running, or cut off from the majority)"
	case meta.State == raft.Leader && !meta.QuorumActive:
		// A leader cut off from the majority goes on believing it leads.
		return false, "meta group leader without a majority (cut off from the other nodes)"
	}
	m, err := n.shardMap()
	if err != nil {
		return false, "shard map unreadable: " + err.Error()
	}
	if len(m.Shards) == 0 {
		return false, "no shard map yet"
	}
	return true, "ok"
}
