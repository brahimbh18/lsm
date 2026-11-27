// Command lsm-node runs one node of a replicated LSM key-value cluster.
//
// Every node gets the same --raft and --clients lists; only --id differs.
// Example for a 3-node cluster on three machines:
//
//	lsm-node --id 1 \
//	  --raft    1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001 \
//	  --clients 1=10.0.0.1:6380,2=10.0.0.2:6380,3=10.0.0.3:6380 \
//	  --data-dir /var/lib/lsm
//
// Clients connect to any node with redis-cli -c: followers answer with MOVED
// redirects to the leader, which redis-cli follows.
//
// Adding a machine to a running cluster: start it with --join (its --raft and
// --clients lists include itself and the current members), then run
//
//	redis-cli -c -h <any member> CLUSTER ADD <id> <raft addr> <client addr>
//
// It joins as a learner and becomes a voter once it has caught up.
// CLUSTER REMOVE <id> removes a node; CLUSTER MEMBERS lists the members.
//
// Every flag can also be set in the environment as LSM_<FLAG> (LSM_ID,
// LSM_RAFT, LSM_DATA_DIR, LSM_TLS_CERT, ...); the command line wins.
//
// Security (both optional, both recommended off a trusted network):
//
//	--tls-ca ca.pem --tls-cert node-1.pem --tls-key node-1-key.pem
//	    mutual TLS between nodes and TLS on the client port; generate the
//	    files with lsm-certs. Every node needs certificates of the same CA.
//	LSM_PASSWORD=... (or --requirepass)
//	    clients must AUTH first; nodes use it for requests to each other.
//	    The environment variable keeps it out of the process list.
package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"lsm/internal/cluster"
	"lsm/internal/raft"
	"lsm/internal/tlsutil"
)

func main() {
	id := flag.Uint64("id", 0, "this node's ID (a key in --raft and --clients)")
	raftList := flag.String("raft", "", "Raft addresses of all nodes: 1=host:port,2=host:port,...")
	clientList := flag.String("clients", "", "client (RESP) addresses of all nodes as the nodes reach each other: 1=host:port,...")
	advertiseList := flag.String("advertise-clients", "", "addresses clients outside the nodes' network use, if different from --clients: 1=host:port,... (any subset)")
	raftListen := flag.String("raft-listen", "", "Raft listen address (default :<port of this node in --raft>)")
	clientListen := flag.String("client-listen", "", "client listen address (default :<port of this node in --clients>)")
	dataDir := flag.String("data-dir", "./node-data", "directory for the Raft log and the LSM engine")
	tick := flag.Duration("tick", 100*time.Millisecond, "Raft tick; elections take 10-20 ticks")
	snapshotEvery := flag.Uint64("snapshot-every", 10000, "applied entries between snapshots (log compaction)")
	join := flag.Bool("join", false, "start outside the group and wait for a member to run CLUSTER ADD for this node")
	splitKeys := flag.Int("split-keys", 100000, "split a shard in two when it holds this many keys (0: never)")
	tlsCA := flag.String("tls-ca", "", "cluster CA certificate (PEM); enables TLS with --tls-cert and --tls-key")
	tlsCert := flag.String("tls-cert", "", "this node's certificate (PEM)")
	tlsKey := flag.String("tls-key", "", "this node's private key (PEM)")
	password := flag.String("requirepass", "", "password clients must give with AUTH (default: $LSM_PASSWORD)")
	healthListen := flag.String("health-listen", "", "serve HTTP /livez and /readyz probes on this address (for example :8080)")
	if err := applyEnv(flag.CommandLine, os.Getenv); err != nil {
		log.Fatal(err)
	}
	flag.Parse()
	if *password == "" {
		*password = os.Getenv("LSM_PASSWORD")
	}
	var tlsConfigs *tlsutil.Configs
	if *tlsCA != "" || *tlsCert != "" || *tlsKey != "" {
		var err error
		if tlsConfigs, err = tlsutil.Load(*tlsCA, *tlsCert, *tlsKey); err != nil {
			log.Fatalf("TLS: %v (--tls-ca, --tls-cert and --tls-key go together)", err)
		}
	} else if *password != "" {
		log.Printf("warning: a password without TLS travels in plain text")
	}

	raftAddrs, err := cluster.ParseAddrs(*raftList)
	if err != nil {
		log.Fatalf("--raft: %v", err)
	}
	clientAddrs, err := cluster.ParseAddrs(*clientList)
	if err != nil {
		log.Fatalf("--clients: %v", err)
	}
	advertised, err := cluster.ParseAddrs(*advertiseList)
	if err != nil {
		log.Fatalf("--advertise-clients: %v", err)
	}
	if len(raftAddrs) == 0 || len(raftAddrs) != len(clientAddrs) {
		log.Fatal("--raft and --clients must list the same nodes")
	}
	for node := range raftAddrs {
		if _, ok := clientAddrs[node]; !ok {
			log.Fatalf("node %d is in --raft but not in --clients", node)
		}
	}

	// Open the probe port before starting the node, so a busy port fails
	// the start instead of a running node.
	var healthListener net.Listener
	if *healthListen != "" {
		if healthListener, err = net.Listen("tcp", *healthListen); err != nil {
			log.Fatalf("--health-listen: %v", err)
		}
	}

	node, err := cluster.Start(cluster.Config{
		ID: raft.NodeID(*id), RaftAddrs: raftAddrs, ClientAddrs: clientAddrs,
		RaftListen: *raftListen, ClientListen: *clientListen,
		DataDir: *dataDir, TickInterval: *tick, SnapshotEvery: *snapshotEvery, Join: *join, SplitKeys: *splitKeys,
		TLS: tlsConfigs, Password: *password, AdvertisedClientAddrs: advertised,
	})
	if err != nil {
		log.Fatalf("start node %d: %v", *id, err)
	}
	log.Printf("node %d: clients on %s, raft on %s, data in %s (%d-node cluster, tls %v, password %v)",
		*id, node.ClientAddr(), raftAddrs[raft.NodeID(*id)], *dataDir, len(raftAddrs), tlsConfigs != nil, *password != "")

	if healthListener != nil {
		health := &http.Server{Handler: healthHandler(node.Ready), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := health.Serve(healthListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("health endpoint: %v", err)
			}
		}()
		defer health.Close()
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	<-signals
	log.Printf("node %d: shutting down", *id)
	if err := node.Stop(); err != nil {
		log.Printf("node %d: shutdown: %v", *id, err)
		os.Exit(1)
	}
}
