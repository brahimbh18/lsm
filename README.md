# LSM Key-Value Store

An educational Log-Structured Merge-tree (LSM) key-value store in Go with a
RESP2-compatible TCP server, and a replicated, sharded cluster built on it with
a from-scratch Raft implementation ([docs/distributed.md](docs/distributed.md)).

## Architecture

The project maintains a clean separation between the storage engine internals and the RESP2 server:

```text
                 External programs / redis-cli
                              │ RESP2
                              ▼
              ┌───────────────────────────┐
              │        RESP2 Server       │
              │   (internal/server)       │
              │                           │
              │ SET / GET / DEL / PING    │
              │                           │
              └─────────────┬─────────────┘
                            │
                            ▼
                      ┌───────────┐
                      │ engine.DB │
                      └─────┬─────┘
                            │
             ┌──────────────┼──────────────┐
             ▼              ▼              ▼
         MemTables         WAL        L0 SSTables
             │
             ▼
        Flush Worker
```

- **RESP2 Server**: A thin adapter translating RESP2 commands into calls to its
  `server.Store` interface. The production implementation is `engine.DB`; the
  parser lives in `internal/protocol` and has no storage or socket dependency.
- **engine.DB**: Coordinates active and frozen MemTables, WAL logging, and background SSTable flushes.

The engine accepts one database data directory and keeps its storage
mechanisms separated beneath it:

```text
data/
├── wal/
└── tables/
```

## Record formats

Writes receive monotonically increasing sequence numbers from `engine.DB`. The WAL record format is a 16-byte big-endian header (`keyLen` uint32,
`valueLen` uint32, `seq` uint64), followed by key bytes, value bytes, and the
existing 4-byte CRC-32 checksum. The high bit of `keyLen` marks a tombstone;
tombstones must have a zero `valueLen`. SSTable records use the same header and
tombstone flag, followed by key and value bytes. The index and footer formats
are unchanged.

This reserves key lengths with the high bit set and is an intentional on-disk
format change for tombstone records. Existing records with ordinary key
lengths remain readable; no migration is provided for old files containing
reserved-length keys.

---

## Compaction policy

Memtables default to 16 MiB. A flush creates one L0 SSTable whose exact size
depends on key/value lengths and SSTable metadata. Compaction uses on-disk
bytes rather than file count as the level-pressure metric:

- L0 compaction starts at 64 MiB or four files, whichever comes first.
- L1 targets 640 MiB.
- Each following level targets 10 times the previous level.
- L0 uses a file-count trigger because L0 files can overlap and increase read
  amplification; higher levels use byte pressure only.

The thresholds are represented by `storage/compaction.CompactionPolicy`. The
engine triggers automatic L0 compaction from accumulated bytes or four files,
whichever comes first. The
`storage/sstable` package provides SSTable encoding and decoding, while
`storage/compaction` provides overlap selection and `CompactSSTables`, which
merges tables by sequence number while retaining tombstones. Level membership
and ranges are persisted in the table manifest. Compaction runs as independent
bounded passes: an L0 pass can promote to L1, and later passes can promote L1
to L2 and so on. A dedicated serialized compaction worker continuously rescans
level pressure after each pass, without recursively loading all levels into one
operation. Input files are removed only after the manifest update is durable.

---

## Starting the Server

Build and start the RESP2 server using `cmd/lsm-server`:

```bash
go run ./cmd/lsm-server --addr :6380 --data-dir ./data --wal-sync everysec --wal-sync-interval 1s
```

Command-line flags:
- `--addr`: RESP2 TCP listen address (default: `:6380`).
- `--data-dir`: Database root directory; WALs and SSTables are stored in its `wal/` and `tables/` subdirectories (default: `./data`).
- `--wal-sync`: WAL durability policy: `always` (default), `everysec`, or `never`.
- `--wal-sync-interval`: Background sync interval used by `everysec` (default: `1s`).
- `--tls-cert`, `--tls-key`: serve TLS with this certificate and key (PEM).
- `--requirepass` (or `LSM_PASSWORD`): clients must `AUTH` with this password.

`everysec` acknowledges writes after they reach the WAL file and syncs the
active WAL periodically; it also performs a final sync during graceful
shutdown. `never` does not call `fsync`, including during graceful shutdown.

At startup, the server prints:
```text
LSM RESP2 server listening on :6380
data directory: ./data
wal sync policy=always interval=1s
```

The server cleanly shuts down on `SIGINT` (Ctrl+C) and `SIGTERM`:
1. Ceases accepting new RESP2 connections.
2. Gracefully finishes in-flight requests.
3. Closes `engine.DB` and drains background flush and compaction workers before
   process exit.

---

## Interacting with the Server (redis-cli)

### Set and get a key

```bash
redis-cli -p 6380 SET foo hello
redis-cli -p 6380 GET foo
```

### Delete a key

```bash
redis-cli -p 6380 DEL foo
```

The server supports only these commands:

| Command | Reply |
|---|---|
| `SET key value` | `OK`; overwrites an existing value |
| `GET key` | the value, or `(nil)` if the key is missing |
| `DEL key` | `1` if the key existed, `0` otherwise (one key per call) |
| `PING` | `PONG` (health check) |
| `AUTH [default] password` | `OK` when a password is configured and matches |

Any other command replies `ERR unknown command`. Cluster nodes add admin
commands (`STATUS`, `SHARDS`, `CLUSTER ...`, `SHARD ...`); see
[docs/distributed.md](docs/distributed.md#admin-commands).

---

## Running a Cluster

`cmd/lsm-node` runs one node of a replicated, sharded cluster. Every node gets
the same address lists; only `--id` differs. Clients connect to any node:
`redis-cli -c` follows the `MOVED` redirects to the right shard leader.

### On one machine

```bash
scripts/local-cluster.sh start 3      # nodes on 127.0.0.1:6381-6383 (Raft on 7001-7003)
redis-cli -c -p 6381 SET hello world
redis-cli -p 6382 STATUS
scripts/local-cluster.sh stop
```

Or with Docker (three containers on the host network, data in named volumes):

```bash
docker compose -f deploy/docker-compose.yml up -d --build
redis-cli -c -p 6381 SET hello world
```

Add `-f deploy/docker-compose.tls.yml` (and set `LSM_PASSWORD`) for mutual
TLS and a password; the file shows how to fetch the CA certificate for clients.

### On several machines

```bash
lsm-node --id 1 \
  --raft    1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001 \
  --clients 1=10.0.0.1:6380,2=10.0.0.2:6380,3=10.0.0.3:6380 \
  --data-dir /var/lib/lsm
```

Every flag can also come from the environment as `LSM_<FLAG>` (`LSM_ID`,
`LSM_RAFT`, `LSM_DATA_DIR`, ...). `deploy/systemd/` has a service unit and an
example environment file.

- **Adding a node:** start it with `--join`, then run
  `CLUSTER ADD <id> <raft addr> <client addr>` on any member. Shards rebalance
  onto it.
- **Removing a node:** `CLUSTER REMOVE <id>`; its replicas move to other nodes,
  then it deletes its copies.
- **Shards** split automatically at `--split-keys` keys (default 100,000).
- **Security:** `lsm-certs --dir certs --nodes 1,2,3 --hosts <node IPs>`
  creates a CA and node certificates; start nodes with
  `--tls-ca certs/ca.pem --tls-cert certs/node-N.pem --tls-key certs/node-N-key.pem`
  and `LSM_PASSWORD=...`. Clients: `redis-cli --tls --cacert certs/ca.pem -a <password>`.

- **Kubernetes:** `deploy/k8s/lsm.yaml` (StatefulSet, probes, services) and
  `deploy/k8s/kind-test.sh` (end-to-end test on kind); see `deploy/k8s/README.md`.
- **Behind a load balancer or NodePort:** `--advertise-clients` sets the
  addresses outside clients are redirected to.
- **Probes:** `--health-listen :8080` serves `/livez` and `/readyz`.

Systems that run clusters (a control plane) can rely on
[docs/integration.md](docs/integration.md).

`go run ./cmd/lsm-chaos --binary <lsm-node binary> --nodes 5 --duration 60s`
kills nodes at random while writing, then verifies every acknowledged write.

---

## Running Tests

Run all unit tests:

```bash
go test ./...
```

Run tests with data race detection:

```bash
go test -race ./...
```
