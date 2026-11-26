# Architecture and Current Behavior

This document records behavior found in the implementation. Paths are relative to the repository root. If this document conflicts with the source, the source is authoritative. Items marked **Unverified** need targeted testing; items marked **Not implemented** are not available behavior.

## Components

- `cmd/lsm-server/main.go`: opens the engine and serves TCP, with WAL sync and address options.
- `internal/server/server.go`: accepts connections, parses commands through `internal/protocol`, and invokes a `Store` interface. It handles a bounded number of connections with a semaphore. Supported commands are `SET key value`, `GET key`, `DEL key` (single key), and `PING`; any other command replies `ERR unknown command`.
- `internal/protocol/{parse,encode,types}.go`: RESP request parsing, response encoding, and limits.
- `internal/engine/`: the `DB` engine, split by path:
  - `db.go`: `DB` struct and shared types, stats, `WaitForFlushes`, `Close`.
  - `open.go`: `Open`, recovery, leftover cleanup, WAL/SSTable file enumeration.
  - `write.go`: `Put`/`Delete`, write sequencing, memtable rotation.
  - `read.go`: `Get`, newest-first search order, SSTable pinning.
  - `flush.go`: flush worker, memtable-to-SSTable flush, table metadata.
  - `compaction.go`: compaction worker, level selection, install.
  - `options.go`, `wal_syncer.go`, `errors.go`: options, WAL sync policies, errors.
- `internal/memtable/memtable.go`: skip list of in-memory entries sorted by key; one latest entry per key in each table.
- `internal/wal/{wal,codec,record}.go`: append, sync, replay, and record encoding.
- `internal/storage/sstable/{builder,sstable}.go`: SSTable builder, blocks, index/footer encoding, validation, decoding, and maximum-sequence scan.
- `internal/storage/{storage,manifest}.go`: SSTable files and JSON manifest persistence.
- `internal/fsutil/fsutil.go`: directory fsync helper shared by storage and engine.
- `internal/storage/compaction/{compaction,merge}.go`: thresholds, input selection, and sequence-based merge.

## Data structures and formats

Byte-level diagrams and annotated hex dumps of the WAL, SSTable, and MANIFEST formats are in [on-disk-format.md](on-disk-format.md).

`memtable.Entry` carries byte-slice key/value, `Seq uint64`, and `Tombstone bool`. A `MemTable` is a skip list (up to 16 levels, 1-in-4 promotion) guarded by an `RWMutex`: inserts and lookups take O(log n) steps, and a write to an existing key replaces its entry. `MemTable.All` iterates entries in key order without copying, for flushing frozen tables. `DB.lastSequence` assigns increasing sequence numbers during writes and is restored from SSTables and replayed WALs.

WAL records have a 16-byte big-endian header: key length (uint32), value length (uint32), and sequence (uint64), followed by key, value, and a 4-byte CRC-32. The high key-length bit marks a tombstone; tombstones have zero value length. The next bit marks a record that is followed by more records of the same atomic batch, which limits WAL keys to 2³⁰−1 bytes. WAL replay applies a batch only after reading its last record, truncates an incomplete trailing record or unfinished batch, rejects a complete record with a bad checksum, and rejects tombstones with a value. See `wal.encode`, `WAL.AppendEntry`, and `WAL.Replay`.

SSTable records use the same 16-byte header and tombstone flag, followed by key and value. Records are grouped into blocks up to `sstable.MaxBlockSize` (4 KiB, except a single oversized record); each block is followed by a CRC-32C. The index holds one entry per block (offset, size, first key). A 32-byte footer stores the index offset, size, and CRC-32C, the format version, and the magic number `LSMTABLE`. `sstable.NewReader` verifies the footer and index; `Reader.Get` binary-searches first keys and reads and verifies one block. `DecodeSSTable` verifies and decodes every block.

The `tables/MANIFEST` file is JSON containing a `Tables` list and `min_live_wal_id`. Each `TableMeta` stores ID, level, size, smallest key, and largest key. The WAL boundary is the smallest ID that recovery must replay; lower IDs have been installed in SSTables. `WriteManifest` writes `MANIFEST.tmp`, syncs that file, closes it, and renames it to `MANIFEST`, then syncs `tables/` (`fsutil.SyncDir`). That one directory sync makes both the rename and every SSTable created earlier in `tables/` durable, so a successful `WriteManifest` is the commit point after which WALs and compaction inputs may be deleted. SSTable file names are six-digit numeric IDs with `.sst`; WAL names are `wal-` plus a six-digit ID and `.log`. These ID namespaces are independent.

## Write flow

`DB.Put`, `DB.Delete`, and `DB.Write` (an atomic `Batch` of puts and deletes) call `DB.write` (`internal/engine/write.go`), which uses leader/follower group commit. Each request is one atomic unit: a single operation or a whole batch. The leader writes each request's records as one WAL batch (the batch flag on all records but the last), and inserts the group into the memtable while holding `applyMu` exclusively; `Get` holds `applyMu` shared while looking up memtables, so a reader sees a batch entirely or not at all. Each writer queues a request under `writeMu`. If no write group is running, that writer becomes the leader; otherwise it waits. The leader takes every queued request, checks closed/error/sequence-overflow state, assigns consecutive sequence numbers in queue order, appends all records to the active WAL with one `write` call (`WAL.AppendEntries`), applies the WAL sync policy once for the whole group, inserts the entries into the active memtable in sequence order, and wakes the followers with their result. Leadership then passes to the first writer that queued meanwhile. A write is therefore durable (under `always`) before it becomes visible, and a failed group fails every write in it. `MemTable.PutEntry` clones key/value slices. `always` syncs once per group before any write in it returns; `everysec` marks the active WAL dirty for background sync and syncs it during rotation or close; `never` does not request sync. Consequently, an acknowledged write under `everysec` or `never` can be lost after abrupt failure before its WAL is durable.

When the active memtable reaches its configured byte count after a group, the leader (the only goroutine on the write path) creates a new WAL/memtable, freezes the old memtable, appends the frozen table to `frozenMemtables`, and queues a flush. The size counts key and value bytes for the current unique entry per key; it does not include SSTable/WAL overhead.

## Read flow

`DB.Get` briefly takes `db.mu` to capture the active memtable, frozen memtable pointers, and manifest table metadata as one snapshot. It pins each table ID in that snapshot and releases the lock. It then searches layers from newest to oldest and stops at the first layer that holds the key: the active memtable, frozen memtables (newest first), L0 tables (highest ID first, since only flushes create L0 tables and they allocate IDs in flush order), then L1, L2, and so on. A tombstone found first returns not-found. For each SSTable whose manifest key range covers the key, it acquires the table from the table cache (`table_cache.go`) and reads at most one block. The cache keeps up to `Options.TableCacheSize` tables (default 256) open with their parsed index, evicting the least recently used; a miss opens the file through `Storage.OpenTable`, which reads and verifies the footer and index. Cached tables are reference counted, so a table evicted or deleted while a `Get` is using it is closed only after that `Get` releases it. Compaction evicts each input from the cache before deleting its file, and `Close` closes all cached tables. It releases table pins when finished.

Stopping early is correct because layer order matches sequence order: flushes and compactions move data only from newer layers to older ones, and L1+ tables within a level do not overlap. Recovery preserves this by replaying only WAL records whose sequence is above the highest sequence in the manifest's SSTables (see Startup and recovery).

If a table whose key range covers the key fails to open or read (for example a block checksum mismatch), `Get` returns the error with no value instead of skipping that table: the damaged table might hold the newest version, so any answer could be stale. The RESP server replies `-ERR internal storage error` for `GET` and `DEL` when a read fails.

## Flush flow

The single flush worker consumes `flushQueue`. `DB.flush` iterates the frozen memtable in place (`MemTable.All`, no copies) and streams its entries through `Storage.WriteTable` into a new L0 SSTable file: an `sstable.Writer` encodes records into one reusable block buffer and writes each full block through a 256 KiB `bufio.Writer`, so only one block and the index are held in memory. The writer's `Summary` supplies the table's size, block count, and key range. The file is synced and closed (and removed on any error), then the flush serializes the manifest install. It writes a manifest containing the new table and advances `min_live_wal_id` through the WAL IDs represented by that frozen state. After the manifest write succeeds, one `db.mu` critical section publishes the new in-memory manifest and removes the frozen table from the read view. It then closes and removes the represented WAL files. A reader that captured the old frozen table keeps its Go pointer and can finish safely; readers starting after publication find the SSTable. Flush failures are stored as `flushErr`, causing later writes to fail. `WaitForFlushes` waits on `flushPending`, which includes queued/running compaction requests as well as flush work.

Because `WriteManifest` syncs `tables/` before returning, the WAL deletion in `wal/` cannot reach disk ahead of the manifest install, including after power loss. A lost WAL deletion is harmless: `Open` removes WALs below the boundary. New WAL files are made durable by syncing `wal/` after creation, unless the sync policy is `never`. `Open` also syncs `DataDir` and its parent so newly created data directories survive power loss. If a compaction's manifest write fails, the output file is kept, because the rename may have reached disk before the failure; `Open` removes it later if it is unreferenced.

## Startup and recovery

`engine.Open` creates `wal/` and `tables/`, enumerates IDs, opens storage, reads the manifest, and, only when no `MANIFEST` file exists, reconstructs it from the discovered SSTables that decode (a missing `MANIFEST` with tables present means a crash during the first flush, whose records are still in a WAL). It then deletes every SSTable the manifest does not reference: partial or uninstalled flush/compaction outputs and replaced compaction inputs. This cleanup runs only in `Open`, before the workers start, because a running flush has a written but not-yet-listed table. It restores the sequence counter from the manifest's `max_sequence`, without reading any table data; for a manifest that lacks the field, it derives the value once by reading every table. It then opens each manifest-referenced table through the table cache, reading only its footer and index; a referenced table that is missing or has an invalid footer or index fails `Open`, while damage inside a data block is reported by the read that hits it. It deletes WALs below `min_live_wal_id` (their records are in installed tables) and replays every WAL whose ID is at least `min_live_wal_id` into one active memtable; the highest replayed WAL remains open for appends, while earlier replayed WALs are closed and retained until the active memtable flushes. If no WAL is eligible, it creates a new WAL ID above the manifest boundary and existing WAL IDs. SSTable IDs are not consulted when deciding which WALs to replay. A manifest without this field has the zero value, so all extant WALs are replayed conservatively.

`WAL.Replay` truncates an incomplete final record to the end of the last complete record and syncs the file, so appends after recovery are not hidden behind torn bytes. Recovery enforces the memtable size limit at WAL boundaries: when the replayed memtable reaches the limit after a whole WAL, it is frozen and replay continues into a new memtable. Frozen recovered memtables are queued for flushing, oldest first, once the flush worker starts and before `Open` returns, so no later rotation can be flushed ahead of them. A memtable is never cut inside a WAL, because a flush marks whole WALs as installed; recovery memory is therefore bounded by about the limit plus one WAL.

The manifest boundary is advanced only by a successful ordered flush, in the same manifest update that installs the output SSTable. Thus compaction output IDs cannot affect recovery. A manifest without a boundary (zero value, for example one rebuilt after a crash during the first flush) replays every WAL. Replay therefore skips any record whose sequence is at or below the highest sequence in the manifest's SSTables: flushes run in WAL order and sequences only grow, so such a record is already in an SSTable. This keeps every memtable entry newer than every SSTable entry, which the newest-first `Get` relies on.

## Scan flow

`DB.Scan(start, end)` returns an `Iterator` over live keys in `[start, end)` (nil bounds are open). Under `db.mu` it captures the active and frozen memtables and the manifest tables and pins those tables; under `applyMu` (shared) it copies the memtable entries in range, so the snapshot never holds part of a batch. Each SSTable whose key range overlaps the scan is read lazily through the table cache with `Reader.IterFrom`, which starts at the only block that can hold `start`. A heap merges all sources by key, highest sequence first; older versions are skipped and a key whose newest version is a tombstone is omitted. Writes, flushes, and compactions after `Scan` returns do not affect the iterator. `Close` releases the cached tables and the pins; until then, compaction waits before deleting the iterator's input files. A read error is returned by `Scan` (when positioning) or by `Iterator.Err`.

## Flush and checkpoint API

`DB.Flush` submits an empty request flagged `flush` through the write group; the leader rotates the active memtable even if it is not full (when it holds anything), and `Flush` then waits for all pending flushes and compactions. A flush request completes only after that rotation, even when another writer leads its group: if it completed earlier, its wait could start before the rotation queued the memtable and return with the data still in memory. A rotation error is returned to every flush request in the group. `DB.Checkpoint(dir)` requires `dir` to be missing or empty. It calls `Flush`, snapshots the manifest and pins its tables (so compaction cannot delete them meanwhile), hard-links each SSTable into `dir/tables` (copying it when a link fails, for example across filesystems), writes a MANIFEST there, creates an empty `dir/wal`, and syncs the new directories. The checkpoint holds every write completed before `Checkpoint` was called and opens with `Open` as a separate database. Because SSTables are immutable, the links stay valid after the source database compacts the originals away.

## Compaction flow

After a successful flush, `requestCompactionLocked` queues work if the one-slot compaction queue is available. A dedicated worker repeatedly calls `compactOneTriggeredLevel`. L0 triggers on accumulated bytes or file count; higher levels trigger on byte budget. Defaults are 64 MiB L0, four L0 files, and a 10x level multiplier.

`SelectCompaction` takes every source table at L0, or the first source table at higher levels, plus next-level tables whose key ranges overlap. The engine opens each input with `Storage.OpenTable` and streams `compaction.Merge`, a heap-based k-way merge over per-table `sstable.Iterator`s, into `Storage.WriteTable`. Each iterator reads and verifies one block at a time into a reused buffer, so memory use is about one block per input plus the indexes, independent of input size. For equal keys the merge keeps the greatest sequence; it retains tombstones. The engine snapshots input metadata and performs reads, merge, and output write without `manifestMu`. It then takes `manifestMu` for installation, verifies that all input IDs remain in the current manifest, and builds the replacement from that current manifest so L0 files flushed meanwhile are preserved. After the manifest is written, it publishes the new view. `Get` pins SSTable IDs while reading; compaction waits for pins on its retired inputs to drain before deleting those files. When the output level is the bottommost (no table sits at a deeper level), the merge drops each tombstone together with the older versions it hides, because nothing below could still hold the key; the install step re-checks this against the current manifest. If every entry was dropped, no output table is installed. Above the bottommost level, tombstones are kept. Dropping a tombstone never lowers the manifest's `max_sequence`, so sequence numbers are not reused.

## Concurrency model and invariants

- `DB.mu` protects engine fields and coordinates access to active/frozen state; memtables have independent `RWMutex` locks; each WAL serializes append/sync/replay/close with a mutex.
- `writeMu` guards only the write-group queue (`pending`, `leading`, `writesClosed`) and is never held during I/O. Exactly one leader runs the write path (sequence assignment, WAL append and sync, memtable insert, rotation) at a time. `Close` sets `writesClosed`, waits on `writeCond` until no leader is running, and only then stops the workers and closes WALs, so it cannot interleave with a rotation.
- `manifestMu` serializes manifest persistence and installation. Readers do not hold it during I/O; they snapshot under `db.mu` and pin referenced SSTable IDs. Compaction waits for pinned readers before deleting replaced files.
- One flush worker and one compaction worker serialize their respective background work. The WAL syncer has its own mutex and periodic goroutine under `everysec`.

Correctness constraints to preserve when changing these paths:

1. WAL append precedes memtable visibility; sequence numbers order versions.
2. Frozen memtables are immutable and remain readable while their SSTable is installed.
3. Tombstones suppress all older values; empty byte values remain distinguishable from missing keys.
4. Flush must install its SSTable and advance the manifest WAL boundary before deleting represented WALs. Compaction must not delete inputs before the replacement manifest is durable and readers of older snapshots have finished.
5. Lock ordering must be consistent across write/rotation/close and manifest/read/flush/compaction paths.
6. WAL recovery follows the manifest boundary, never SSTable numeric IDs. The boundary may advance only over WAL IDs whose data is represented by installed tables.

**Resolved deadlock:** previously the rotation path held `rotationMu` and then reacquired `queueMu`, while `DB.Close` held `queueMu` and waited for `rotationMu`. Write groups removed both locks; `TestCloseDuringRotationsDoesNotDeadlock` reproduces the old deadlock and passes with the new path.

## Known limitations and open questions

- **Confirmed:** point lookups read one block per candidate table through the table cache; no Bloom filter is used, so a table whose key range covers a missing key is still searched.
- **Assumption:** durability of creates, renames, and their ordering relies on `fsync` of the containing directory, as on Linux ext4/xfs. Platforms where directory fsync is a no-op are not covered.
- **Confirmed:** the RESP server does not track connection goroutines or wait for them when `Serve` returns. The command's listener shutdown therefore does not itself guarantee in-flight requests are drained before deferred DB close.
- **Not implemented:** replication, consensus, multi-process coordination, snapshots, and distributed durability.
- **Unverified:** complete crash consistency for each partial SSTable write, manifest update, rename, and deletion point. Tests currently cover orderly close/reopen and selected flush failures, not systematic power-loss fault injection.
- **Unverified:** race freedom under all supported operation interleavings. Existing concurrency tests cover selected put/get/freeze and put/delete workloads; close during rotation is covered by `TestCloseDuringRotationsDoesNotDeadlock`.
- **Confirmed:** recovery fails if a manifest-referenced SSTable is missing or undecodable, and deletes unreferenced SSTables and WALs below the boundary. Recovery reads only manifest metadata and table footers and indexes, so a block whose CRC does not match is reported by `Get`, not by `Open`.
