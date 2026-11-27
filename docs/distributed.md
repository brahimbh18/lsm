# Replication and Sharding

`cmd/lsm-node` runs one node of a replicated, sharded cluster. This document
describes how the distributed layer is built on the single-node engine
([architecture.md](architecture.md)). Source code is authoritative where the
two disagree.

## Components

| Package | Role |
|---|---|
| `internal/raft` | Raft consensus as a pure state machine: elections with PreVote and leader stickiness, log replication, ReadIndex reads, snapshots, membership changes with learners. No I/O, no goroutines, no clock: the caller drives it with `Tick`, `Step`, `Propose` and processes `Ready`. |
| `internal/raftstore` | Durable Raft state per group: an append-only, checksummed, fsynced file of entries, hard state, and snapshot metadata. |
| `internal/raftnode` | Runs one Raft group: one goroutine owns the `raft.Raft`, saves each `Ready` before sending its messages and applying its committed entries, takes snapshots, and serves `Propose`, `ReadBarrier`, and membership changes. |
| `internal/transport` | TCP between nodes: one connection and queue per peer, framed and checksummed messages tagged with their group, optional mutual TLS. Sends never block. |
| `internal/kv` | The replicated state machine: applies committed commands to an `engine.DB`, owns a shard's key range, splits, and builds and restores snapshots (a tar of an engine checkpoint). `Store` is the client-facing API of one group. |
| `internal/shard` | The shard map: key ranges, their replicas, and the next free group ID. |
| `internal/cluster` | A node: the meta group, the data groups it hosts, the router clients talk to, the replica manager, and the coordinator. |
| `internal/client` | A cluster-aware RESP client: follows `MOVED`, retries `TRYAGAIN`, reuses connections, and supports TLS and AUTH. |
| `internal/tlsutil` | Certificate authority, node certificates, and TLS configurations. |

## Groups

Every node runs a replica of the **meta group** (group 0). It holds the node
list with each node's addresses, and the shard map. Each **data shard** is its
own Raft group with its own log and engine, replicated on up to three nodes
(`Config.Replicas`). On disk, a node has `meta/` and `groups/<id>/`, each with
`raft/` (log, snapshot) and `db/` (engine).

A group's engine runs without per-write fsync: the Raft log is fsynced before
entries are applied, and each applied batch stores the applied index together
with the data, so replay after a crash resumes exactly after the last applied
entry.

## Requests

```
client ──► any node ──► router: shard map lookup
                          ├─ shard not hosted here       → MOVED <a replica>
                          ├─ hosted, this node follower  → MOVED <the leader>
                          └─ hosted, this node leader:
                               write: range check → Raft propose → commit → apply → reply
                               read:  range check → ReadIndex (a heartbeat round confirms
                                      leadership) → wait until applied → read the engine
```

Writes are acknowledged once committed and applied on the leader. Reads are
linearizable. A request that reaches a shard during an election gets
`TRYAGAIN`. A write that a split moved to another shard after routing is
rejected when applied and answered `TRYAGAIN`, never acknowledged.

## Snapshots

Every `SnapshotEvery` applied entries (default 10,000), a group snapshots its
engine and discards the log before that point. A replica too far behind
receives the snapshot instead of entries.

## Splits

The coordinator (on the meta leader) asks each shard's leader for its key
count (`SHARD INFO`). A shard with `SplitKeys` keys or more (default 100,000)
is split at its middle key: the coordinator reserves a group ID in the map
and sends `SHARD SPLIT`, which the shard's leader proposes as an entry in the
shard's own log. When it applies that entry, each replica:

1. seeds the new group with the keys above the split point, as a Raft
   snapshot at index 1 (identical on every replica, and sent by the new
   group's leader to replicas added later);
2. in one engine batch, deletes those keys and shrinks its own range;
3. flushes the engine, so the split cannot be lost and replayed after the
   new group has started;
4. starts the new group.

The coordinator then records both halves in the shard map. Shards are not
merged back.

## Rebalancing

The shard map says where replicas should be; each group's membership says
where they are. The coordinator reconciles the two one change per round: it
adds replicas the map lists (as learners, promoted once caught up) and
removes extra replicas only after every listed replica votes. When all groups
match, it improves the map: replacing replicas on nodes that left, fixing
replica counts, and moving one replica at a time from the node with the most
replicas to the one with the fewest. A node deletes its copy of a shard only
after the shard's group no longer counts it as a member.

## Membership

`CLUSTER ADD <id> <raft addr> <client addr>` adds a node to the meta group
(it must have been started with `--join`); `CLUSTER REMOVE <id>` removes it,
after which the rebalancer moves its replicas away. A membership change takes
effect when appended, and the next waits until it commits (one change at a
time; no joint consensus).

## Security

With `--tls-ca/--tls-cert/--tls-key`, node-to-node connections use mutual TLS
(each end verifies the other's certificate against the cluster CA; host names
are not checked between nodes) and the client port serves TLS. With a
password (`LSM_PASSWORD`), clients must `AUTH` on each connection before any
command but `PING`; nodes use the password for their requests to each other.
`lsm-certs` creates the CA and node certificates.

## Admin commands

| Command | Reply |
|---|---|
| `STATUS` | this node's meta role and term, then one line per hosted shard |
| `SHARDS` | the shard map, one line per shard |
| `CLUSTER MEMBERS` / `ADD` / `REMOVE` | node list; add or remove a node |
| `SHARD INFO <id>` | range, key count, middle key, members, last split |
| `SHARD MEMBERS <id>` | the group's voters and learners |
| `SHARD ADD/REMOVE <id> <node>` | change a group's members (used by the coordinator) |
| `SHARD SPLIT <id> <hex key> <child> <peers>` | split a shard (used by the coordinator) |
| `AUTH [default] <password>` | authenticate the connection |
| `INTERNAL` | mark the connection as another node's: its redirects carry internal addresses |

`CLUSTER ADD` takes an optional fifth argument, the node's advertised client
address.

## Addresses and probes

`--clients` lists each node's client port as the other nodes reach it.
`--advertise-clients` optionally lists the addresses clients outside the
nodes' network use: clients are redirected there, while nodes, which send
`INTERNAL` on their connections, are redirected to the internal ones.

`--health-listen` serves `GET /livez` and `GET /readyz` (see
[integration.md](integration.md)). A leader cut off from the majority keeps
believing it leads until it hears of a newer term, so readiness also checks
Raft's `QuorumActive`: whether a majority answered the leader during the
last election timeout.

## Testing

- `internal/raft` runs clusters on a seeded simulated network with lost,
  delayed, and reordered messages, partitions, crashes, compaction, and
  membership changes, and checks after every round that no two nodes apply
  different entries at one index, that every leader holds every committed
  entry, and that each term has at most one leader.
- `internal/cluster` tests run real nodes over loopback TCP: failover, lagging
  replicas catching up from snapshots, membership changes, splits, rebalancing
  after adding and removing nodes, and TLS with a password.
- `cmd/lsm-chaos` runs real `lsm-node` processes, kills them with `SIGKILL`
  while writers run, and verifies every acknowledged write afterwards
  (`--secure` adds TLS and a password).

## Known limitations

- **Placement:** balances replica counts only, not data size, load, or leaders.
- **Shards:** split but never merge.
- **Addresses:** one internal and one advertised client address per node. The
  compose file uses host networking rather than advertised addresses.
- **Membership:** single-step changes only (no joint consensus).
- **Removal detection:** a removed node learns it was removed by asking the
  meta leader once it stops hearing from one.
- **Re-added replicas:** a node that deleted its copy of a shard and is later
  given the shard again starts empty under the same node ID. Raft handles a
  follower that lost its log (the leader backs up past its old match index),
  but a voter that loses state in general is not safe in Raft: operators must
  replace a node that lost its data directory with a new ID.
- **Unverified:** behavior under power loss (as opposed to process crashes) for
  the split and snapshot-install paths beyond the fsync ordering described
  above.
