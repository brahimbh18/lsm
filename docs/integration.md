# Integration Contract

What a system that runs lsm clusters (a database-as-a-service control plane,
for example) can rely on, treating the store as a black box. Internals are in
[distributed.md](distributed.md).

## Artifact

One image (`Dockerfile`) with `lsm-node` (the default entrypoint),
`lsm-server` (single node, no replication) and `lsm-certs`. Runs as user
10001; data in `/data`.

## Configuration

Every `lsm-node` flag can be set as an environment variable `LSM_<FLAG>`
(upper case, `-` → `_`); command-line flags win.

| Variable | Meaning |
|---|---|
| `LSM_ID` | this node's ID, a positive integer, unique and stable for the node's lifetime |
| `LSM_RAFT` | `1=host:port,2=host:port,...`: every node's Raft address. Identical on all nodes |
| `LSM_CLIENTS` | every node's client address as **other nodes** reach it. Identical on all nodes |
| `LSM_ADVERTISE_CLIENTS` | optional: the addresses **clients** use, if different (load balancer, NodePort) |
| `LSM_DATA_DIR` | data directory (persistent volume) |
| `LSM_JOIN` | `true` for a node added to a running cluster (it waits for `CLUSTER ADD`) |
| `LSM_PASSWORD` | optional: clients must `AUTH` |
| `LSM_TLS_CA`, `LSM_TLS_CERT`, `LSM_TLS_KEY` | optional: mutual TLS between nodes, TLS on the client port |
| `LSM_HEALTH_LISTEN` | optional: HTTP probe address, e.g. `:8080` |
| `LSM_SPLIT_KEYS` | shard split threshold (default 100000 keys) |
| `LSM_TICK`, `LSM_SNAPSHOT_EVERY` | Raft tick (default 100ms), log compaction interval (default 10000 entries) |

A new cluster starts when every node listed in `LSM_RAFT` starts without
`LSM_JOIN`. They elect leaders among themselves; nothing else is needed.

## Ports

| Port | Protocol | Who |
|---|---|---|
| Raft (e.g. 7001) | lsm framing, optional mutual TLS | nodes only |
| client (e.g. 6380) | RESP2 (Redis protocol), optional TLS | clients and nodes |
| health (e.g. 8080) | HTTP | probes |

## Client protocol

- **Data:** `SET key value` → `OK`; `GET key` → value or nil; `DEL key` → 1 or 0; `PING` → `PONG`.
- **Auth:** `AUTH <password>` (or `AUTH default <password>`) per connection when a password is set.
- **Connect to any node.** Expect `MOVED 0 <host:port>`: resend the command there.
  Expect `TRYAGAIN ...`: retry shortly (leader election, shard split). `redis-cli -c`
  and `internal/client` do both. Redis Cluster client libraries are not
  supported (no `CLUSTER SLOTS` or `CLUSTER SHARDS`).
- **Guarantees:** writes are durable once acknowledged (replicated to a majority,
  fsynced). Reads are linearizable. A `TRYAGAIN` after a write timeout means the
  outcome is unknown. Values and keys are binary-safe; keys starting with
  `\x00raft/` are reserved.

## Operations

| Action | How |
|---|---|
| health | `GET /livez` (process up), `GET /readyz` (member, meta leader with a majority, shard map present; 503 with a reason otherwise) |
| node state | `STATUS`: role, term, leader, one line per hosted shard |
| shard layout | `SHARDS`: ranges and replicas |
| members | `CLUSTER MEMBERS`: `id role address` per node |
| add a node | start it with `LSM_JOIN=true` and all lists including it, then `CLUSTER ADD <id> <raft addr> <client addr> [<advertised addr>]` on any node. Replicas rebalance onto it |
| remove a node | `CLUSTER REMOVE <id>`; wait until `SHARDS` no longer lists it, then stop it |
| stop | SIGTERM: running commands get up to 5 s to finish, then a clean shutdown (allow 30 s in total) |

Availability: each shard has up to 3 replicas and needs a majority (2 of 3)
to serve. The meta group, on every node, needs a majority of all nodes for
membership and shard-map changes.

## Rules a control plane must follow

1. Node IDs are never reused for a different machine or volume. A node that
   lost its data directory must be removed (`CLUSTER REMOVE`) and added as a
   new ID.
2. Change membership one node at a time: wait for `CLUSTER ADD` or `REMOVE`
   to finish before the next.
3. Don't remove a node before its replicas have moved (`SHARDS`).
4. Keep a majority of nodes running during upgrades: restart one node at a
   time and wait for `/readyz`.
5. Address lists only grow on running nodes. Restarted nodes pick up nodes
   added since from the cluster itself, so the flags need not be updated for
   them.

## Limits

- Placement balances replica counts only (not data size, load, or leaders);
  shards split but never merge.
- One client address per node for nodes, and one advertised address for
  clients.
- Membership changes one node at a time (no joint consensus).
- Tested in-process and with real processes under `kill -9`. The Docker image
  and the Kubernetes manifests have not been run yet.
