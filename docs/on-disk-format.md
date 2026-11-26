# On-Disk Format

This document shows, byte by byte, what the engine writes to disk: the WAL,
SSTables, and the MANIFEST. The hex dumps were produced by the real encoders
(`wal.AppendEntry`, `sstable.Builder.Build`, `storage.WriteManifest`), not
written by hand. If this document and the code disagree, the code wins; see
[architecture.md](architecture.md) for runtime behavior.

All integers are **big-endian** and unsigned.

## Directory layout

```text
<data-dir>/
├── wal/
│   ├── wal-000004.log      ← write-ahead logs, one per memtable
│   └── wal-000005.log
└── tables/
    ├── MANIFEST            ← JSON: which SSTables are live + WAL boundary
    ├── MANIFEST.tmp        ← (only briefly, while a new MANIFEST is written)
    ├── 000005.sst          ← sorted string tables
    └── 000007.sst
```

| File | Name pattern | Written by | ID allocator |
|---|---|---|---|
| WAL | `wal-` + 6-digit ID + `.log` | `wal.Open`, `WAL.AppendEntry` | engine (`nextMemtableID`) |
| SSTable | 6-digit ID + `.sst` | `storage.Storage.WriteWithInfo` | storage (`nextID`) |
| Manifest | `MANIFEST` | `storage.WriteManifest` | — |

WAL IDs and SSTable IDs are **independent counters**. `wal-000007.log` and
`000007.sst` have nothing to do with each other.

---

## 1. The record: shared by WAL and SSTable

Both file types store the same logical entry: a key, a value, a sequence
number, and a tombstone flag. Both start each record with the same
16-byte header.

```text
 byte 0         4         8                        16
      ┌─────────┬─────────┬─────────────────────────┬───────────┬─────────────┐
      │ keyLen  │ valueLen│        sequence         │    key    │    value    │
      │ uint32  │ uint32  │         uint64          │ keyLen B  │ valueLen B  │
      └─────────┴─────────┴─────────────────────────┴───────────┴─────────────┘
      └──────────── 16-byte header ─────────────────┘
```

### The tombstone bit

A delete is stored as a record with a **tombstone** flag. There is no separate
flag byte; the flag is the highest bit of `keyLen`:

```text
 keyLen field (32 bits)
 ┌─┬───────────────────────────────────────────────┐
 │T│            real key length (31 bits)           │
 └─┴───────────────────────────────────────────────┘
  ▲
  └── 1 = tombstone (delete), 0 = normal value

 0x00000003 → key length 3, normal value
 0x80000003 → key length 3, TOMBSTONE
```

Rules:

- A tombstone always has `valueLen = 0`. A tombstone with a value is rejected
  as corrupt on read.
- **WAL only:** the next bit (bit 30) is the **batch flag**, described in the
  WAL section. SSTables do not use it.
- Because the top bit is taken, a key can be at most 2³¹−1 bytes.
- An **empty value** (`valueLen = 0`, bit clear) is a real value and is
  different from a tombstone.

---

## 2. WAL (`wal/wal-NNNNNN.log`)

A WAL file has no header or footer. It is just records appended one after
another, each followed by a CRC-32 checksum.

```text
┌──────────────────────────────┬──────────────────────────────┬─────┐
│           record 1           │           record 2           │ ... │
└──────────────────────────────┴──────────────────────────────┴─────┘

one WAL record:
┌──────────────┬───────┬─────────┬──────────┐
│ header (16B) │  key  │  value  │ CRC (4B) │
└──────────────┴───────┴─────────┴──────────┘
└──────── covered by the CRC ────┘
```

- **CRC**: CRC-32 (IEEE, `crc32.ChecksumIEEE`) over the header, key and value.
- **Record size** = 16 + keyLen + valueLen + 4.

### Atomic batches

A `Batch` (several puts and deletes applied together) is written as
consecutive records. Every record **except the last** has bit 30 of `keyLen`
set, meaning "more records of this batch follow". A single `Put` or `Delete`
is a batch of one: its bit is clear.

```text
 keyLen field in a WAL record
 ┌─┬─┬─────────────────────────────────────────────┐
 │T│M│           real key length (30 bits)          │
 └─┴─┴─────────────────────────────────────────────┘
  ▲ ▲
  │ └── 1 = more records of this batch follow (M)
  └──── 1 = tombstone (T)

 batch {put a, put b, delete c}:  [a  M=1] [b  M=1] [c  T=1 M=0]
                                   └──── applied only once c is read ────┘
```

Replay holds a batch's records until it reads the one with `M=0`, then applies
them all. If the file ends first, because a crash cut the batch short, the
whole batch is dropped and the file is truncated back to where it began. WAL
keys are therefore limited to 2³⁰−1 bytes.

### Example

`Put("cat", "black")` with sequence 42, then `Delete("cat")` with sequence 43:

```text
offset  bytes                                            meaning
──────  ───────────────────────────────────────────────  ─────────────────────────────
                                                         ── record 1: Put ──
0x00    00 00 00 03                                      keyLen   = 3, tombstone bit 0
0x04    00 00 00 05                                      valueLen = 5
0x08    00 00 00 00 00 00 00 2a                          sequence = 42
0x10    63 61 74                                         key      = "cat"
0x13    62 6c 61 63 6b                                   value    = "black"
0x18    97 1f 4e 99                                      CRC-32 of bytes 0x00–0x17
                                                         ── record 2: Delete ──
0x1c    80 00 00 03                                      keyLen   = 3, tombstone bit 1
0x20    00 00 00 00                                      valueLen = 0
0x24    00 00 00 00 00 00 00 2b                          sequence = 43
0x2c    63 61 74                                         key      = "cat"
0x2f    7f fd 17 48                                      CRC-32 of bytes 0x1c–0x2e
                                                                       total: 51 bytes
```

### How replay reads it

```text
          ┌──────────────────────────┐
          │ read 16-byte header      │
          └────────────┬─────────────┘
       clean EOF?      │
   ┌───────────────────┼──────────────────────┐
   ▼                   ▼                      ▼
 done           header cut short       full header
                     → torn tail             │
                                             ▼
                              ┌──────────────────────────────┐
                              │ read key + value + CRC       │
                              └──────────────┬───────────────┘
                          cut short?         │       complete
                       ┌─────────────────────┴───────────┐
                       ▼                                 ▼
                   torn tail                    CRC matches? ── no ──► error: corrupt
                                                         │ yes
                                                         ▼
                                              apply entry, next record

torn tail → Truncate the file to the end of the last complete batch, fsync,
            stop reading. New appends start right after that batch.
```

| Situation | Replay result |
|---|---|
| Clean end of file | done |
| Last record cut short (crash mid-append) | truncated away, replay succeeds |
| File ends inside a batch (last record has `M=1`) | the whole unfinished batch is dropped and truncated away |
| Complete record with wrong CRC | `ErrCorruptRecord`, `Open` fails |
| Tombstone with `valueLen ≠ 0` | `ErrCorruptRecord` |
| `keyLen + valueLen > 64 MiB` | `ErrCorruptRecord` (guards against huge allocations from garbage lengths; the RESP server caps values at 1 MiB) |

---

## 3. SSTable (`tables/NNNNNN.sst`), format version 2

An SSTable is immutable once written. Records are sorted by key, with exactly
one record per key. The file has four parts and is read **from the end**:

```text
offset 0                                                                         end of file
┌─────────┬─────┬─────┬─────────┬─────┬──────────┬──────────────┬──────────────┐
│ block 0 │ crc │ ... │ block N │ crc │  filter  │    index     │ footer (44B) │
└─────────┴─────┴─────┴─────────┴─────┴──────────┴──────────────┴──────────────┘
                                      ▲          ▲                     │
                                      │          └─ footer.indexOffset ┘
                                      └─ indexOffset − footer.filterSize
```

Version 2 added the filter. Version 1 tables are rejected with
`ErrUnsupportedVersion`.

All CRCs in this file (one per block, one for the filter, one for the index) are
**CRC-32C** (Castagnoli), not the IEEE CRC-32 used by the WAL.

### Blocks

A block is SSTable records back to back, followed by a 4-byte CRC-32C of the
block's bytes. SSTable records themselves carry no CRC; the block CRC covers
them all at once.

```text
┌────────────────────────┬────────────────────────┬─────┬──────────────┐
│ header │ key │ value   │ header │ key │ value   │ ... │ CRC-32C (4B) │
└────────────────────────┴────────────────────────┴─────┴──────────────┘
└───────────── block body (covered by the CRC) ────────┘
```

Splitting rule (`sstable.SplitBlocks`): add records to the current block; if
the next record would push it past **4096 bytes** (`MaxBlockSize`), start a
new block first. A single record bigger than 4096 bytes gets a block of its
own.

### Index

One variable-length entry per block, in block order:

```text
┌──────────────────┬──────────────────┬──────────────────┬────────────────┐
│ block offset u64 │  block size u64  │ firstKeyLen u32  │   first key    │  ← block 0
├──────────────────┼──────────────────┼──────────────────┼────────────────┤
│ block offset u64 │  block size u64  │ firstKeyLen u32  │   first key    │  ← block 1
├──────────────────┴──────────────────┴──────────────────┴────────────────┤
│                                 ...                                      │
└──────────────────────────────────────────────────────────────────────────┘
 block size does not include the 4-byte CRC that follows the block
```

The first keys make the index searchable. To find `key`, binary-search for the
**last block whose first key ≤ key**. Since keys are sorted and blocks are
contiguous, that block is the only one that can contain `key`:

```text
 index first keys:   "apple"     "grape"     "melon"     "plum"
                        │           │           │           │
 lookup "kiwi":         └── ≤ ──────┴── ≤ ──┐   └── > ──────┘
                                            ▼
                         read only block 1 (first key "grape")
```

`NewReader` rejects an index unless the blocks start at offset 0, are
contiguous (each block, plus its CRC, ends where the next begins), end exactly
at the index, and have strictly increasing first keys.

### Filter

A **binary fuse filter** over all keys in the table (`internal/storage/filter`).
It answers "might this key be here?": **no** means definitely absent, **yes**
means probably present. It never says no for a key that is present, and says
yes for about 1 in 256 absent keys (0.39%), using about 9 bits per key. It is
a newer, smaller relative of the Bloom filter, and like an SSTable it is built
once and never changed.

```text
┌──────────────┬────────────────────┬────────────────────┬───────────────────────────┐
│ seed  uint64 │ segmentLength u32  │ segmentCount u32   │ fingerprints (1 B each)   │
└──────────────┴────────────────────┴────────────────────┴───────────────────────────┘
 fingerprint count = (segmentCount + 2) × segmentLength
 an empty table has segmentCount = 0 and no fingerprints
```

How a key is checked:

```text
key ─► FNV-1a hash ─► mixed with seed ─► three slots, one in each of
                                         three consecutive segments
                                            │      │      │
                                           f[a] ^ f[b] ^ f[c]  ==  fingerprint(hash) ?
                                                                    yes ─► maybe present
                                                                    no  ─► definitely absent
```

The builder fills the fingerprint array so that for every key in the table the
XOR of its three slots equals the key's 8-bit fingerprint. For any other key
the XOR is effectively random, so it matches only 1 time in 256.

### Footer

The last 44 bytes of the file, always the same size so a reader knows where
to find it:

```text
 0             8             16            24        28        32        36               44
 ┌─────────────┬─────────────┬─────────────┬─────────┬─────────┬─────────┬────────────────┐
 │ indexOffset │ indexSize   │ filterSize  │indexCRC │filterCRC│ version │ magic          │
 │ uint64      │ uint64      │ uint64      │ uint32  │ uint32  │ uint32  │ "LSMTABLE"     │
 └─────────────┴─────────────┴─────────────┴─────────┴─────────┴─────────┴────────────────┘
```

The filter sits directly before the index, so its offset is
`indexOffset − filterSize`.

### How a lookup reads the file

```text
1. read last 44 bytes  ─► magic == "LSMTABLE"?   no ─► ErrNotSSTable
                          version == 2?          no ─► ErrUnsupportedVersion
                          filter + index fit before footer?  no ─► ErrMalformedRecord
2. read filter, index  ─► CRCs match footer?     no ─► ErrChecksumMismatch
   (steps 1–2 happen once per table; the table cache keeps the result)
3. filter says "absent"?  ─► not found, no block read
4. binary-search first keys ─► pick ONE block
5. read that block + CRC    ─► CRC matches?      no ─► ErrChecksumMismatch
6. scan records until key == target (found) or key > target (not found)
```

Measured on four 4 MiB tables: a lookup for a missing key that falls inside a
table's key range takes about 2.0 µs instead of 7.2 µs, because step 3 ends
it before any block is read.

On a ~16 MiB table this reads about 0.13 MiB (mostly the index) instead of the whole file, and is
about 33× faster than decoding the entire table.

### Example

`apple = "red"` (sequence 7) and `cat` deleted (sequence 9), built into one
table (144 bytes):

```text
offset  bytes                                            meaning
──────  ───────────────────────────────────────────────  ─────────────────────────────
                                                         ══ block 0 body (0x00–0x2a) ══
0x00    00 00 00 05                                      keyLen   = 5
0x04    00 00 00 03                                      valueLen = 3
0x08    00 00 00 00 00 00 00 07                          sequence = 7
0x10    61 70 70 6c 65                                   key      = "apple"
0x15    72 65 64                                         value    = "red"
0x18    80 00 00 03                                      keyLen   = 3, TOMBSTONE
0x1c    00 00 00 00                                      valueLen = 0
0x20    00 00 00 00 00 00 00 09                          sequence = 9
0x28    63 61 74                                         key      = "cat"
0x2b    1e ca 41 3d                                      block 0 CRC-32C of 0x00–0x2a
                                                         ══ filter (0x2f–0x4a) ══
0x2f    6e 78 9e 6a a1 b9 65 f4                          seed
0x37    00 00 00 04                                      segment length = 4
0x3b    00 00 00 01                                      segment count  = 1
0x3f    00 00 00 00 00 00 b1 00 00 00 00 a6              12 fingerprints ((1+2) × 4)
                                                         ══ index (0x4b–0x63) ══
0x4b    00 00 00 00 00 00 00 00                          block 0 offset    = 0
0x53    00 00 00 00 00 00 00 2b                          block 0 size      = 43
0x5b    00 00 00 05                                      first key length  = 5
0x5f    61 70 70 6c 65                                   first key         = "apple"
                                                         ══ footer (0x64–0x8f) ══
0x64    00 00 00 00 00 00 00 4b                          index offset = 75
0x6c    00 00 00 00 00 00 00 19                          index size   = 25
0x74    00 00 00 00 00 00 00 1c                          filter size  = 28
0x7c    90 86 64 68                                      index CRC-32C of 0x4b–0x63
0x80    02 68 62 cc                                      filter CRC-32C of 0x2f–0x4a
0x84    00 00 00 02                                      format version = 2
0x88    4c 53 4d 54 41 42 4c 45                          magic = "LSMTABLE"
```

This filter says "maybe" for `apple` and `cat` and "no" for `dog`.

### WAL record vs SSTable record

| | WAL | SSTable |
|---|---|---|
| Header | 16 bytes | 16 bytes (identical) |
| Tombstone | high bit of `keyLen` | high bit of `keyLen` |
| Checksum | CRC-32 (IEEE) per record | CRC-32C per block, plus one each for the filter and index |
| Order | arrival order | sorted by key |
| Same key twice | yes (every write is logged) | no (newest version only) |
| File structure | records only | blocks + filter + index + footer |
| Magic number / version | none | `LSMTABLE`, version 2 |

### Table metadata in two places

The manifest's `smallest`/`largest` and the SSTable index store related but
different information:

| | Manifest `smallest` / `largest` | SSTable index first keys |
|---|---|---|
| Granularity | whole table | one entry per block |
| Question it answers | "could this table contain the key?" | "which block in this table could?" |
| Read from | memory (the manifest is loaded at `Open`) | the table file |
| Used by | `Get` to skip tables; compaction to find overlaps | `Reader.Get` to read one block |

The filter adds a third, finer question between the two: once the manifest
says a table's key **range** covers the key, the filter asks whether that
exact **key** is (probably) in the table, before the index is used to pick a
block.

---

## 4. MANIFEST (`tables/MANIFEST`)

The MANIFEST is a JSON file listing every live SSTable. A `.sst` file that is
not listed here is not part of the database (`Open` deletes it).

```json
{
  "tables": [
    { "id": 7, "level": 0, "size": 75,   "smallest": "YXBwbGU=", "largest": "Y2F0" },
    { "id": 5, "level": 1, "size": 4120, "smallest": "YQ==",     "largest": "bQ==" }
  ],
  "min_live_wal_id": 4,
  "max_sequence": 1234
}
```

| Field | Type | Meaning |
|---|---|---|
| `tables[].id` | number | SSTable ID → file `tables/000007.sst` |
| `tables[].level` | number | LSM level: 0 for flush output, n+1 for compaction output from level n |
| `tables[].size` | number | file size in bytes (used for compaction triggers) |
| `tables[].smallest` | base64 | smallest key in the table (`"YXBwbGU="` = `"apple"`) |
| `tables[].largest` | base64 | largest key in the table (`"Y2F0"` = `"cat"`) |
| `min_live_wal_id` | number | WALs with a **lower** ID are already in SSTables; omitted when 0 |
| `max_sequence` | number | highest sequence number ever written to an SSTable; never decreases, even when compaction drops the entry that carried it. `Open` restores the sequence counter from it without reading tables. Omitted when 0 |

Keys are `[]byte` in Go, which `encoding/json` writes as base64.

### The WAL boundary

```text
 min_live_wal_id = 4

 wal-000002.log   wal-000003.log │ wal-000004.log   wal-000005.log
 ───────────────────────────────┼────────────────────────────────
   data already in SSTables     │   data only in WALs
   → deleted on Open            │   → replayed on Open
```

### Atomic replace

The MANIFEST is never edited in place. `WriteManifest` always does:

```text
1. write  tables/MANIFEST.tmp           (full new JSON)
2. fsync  MANIFEST.tmp                   → contents on disk
3. rename MANIFEST.tmp → MANIFEST        → atomic: readers see old or new, never half
4. fsync  tables/                        → the rename (and any new .sst) survives power loss
```

Only after step 4 may the engine delete WALs or compaction inputs.

---

## 5. How the three fit together

### Flush (memtable → L0 SSTable)

```text
 memtable (frozen)       wal-000004.log
        │                      │
        ▼                      │
 1. build + write 000007.sst   │       (fsync file)
        │                      │
        ▼                      │
 2. WriteManifest:             │
    tables += {id 7, level 0}  │
    min_live_wal_id = 5        │       (fsync file, rename, fsync tables/)
        │                      │
        ▼                      ▼
 3. delete wal-000004.log  ◄───┘       only now; data is safely in 000007.sst
```

### Compaction (level n → level n+1)

```text
 inputs: 000005.sst (L0), 000006.sst (L1)
        │
        ▼
 1. merge (newest sequence per key wins; tombstones dropped only at the bottom level)
    → write output files of about TargetFileSize each (000008.sst, 000009.sst, ...)
        │
        ▼
 2. WriteManifest: remove 5 and 6, add {id 8, level 1}
        │
        ▼
 3. wait for readers still using 5 and 6, then delete them
```

### What a crash leaves behind, and how Open cleans it

| Crash point | Left on disk | On next Open |
|---|---|---|
| During a WAL append | torn last record | truncated away |
| Flush step 1 | partial or complete `.sst`, not listed | deleted (data still in WAL, which is replayed) |
| Between flush steps 2 and 3 | WAL below `min_live_wal_id` | deleted (data is in the listed SSTable) |
| Compaction step 1 | output `.sst`, not listed | deleted (inputs still listed) |
| Between compaction steps 2 and 3 | old inputs, not listed | deleted (output is listed) |
| First flush, before any MANIFEST exists | `.sst` with no MANIFEST | adopted if it decodes, deleted otherwise; WALs replayed |

---

## Known gaps in the format

- **No WAL magic number or version**: only SSTables are self-identifying.
