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

torn tail → Truncate the file to the end of the last complete record, fsync,
            stop reading. New appends start right after that record.
```

| Situation | Replay result |
|---|---|
| Clean end of file | done |
| Last record cut short (crash mid-append) | truncated away, replay succeeds |
| Complete record with wrong CRC | `ErrCorruptRecord`, `Open` fails |
| Tombstone with `valueLen ≠ 0` | `ErrCorruptRecord` |
| `keyLen + valueLen > 64 MiB` | `ErrCorruptRecord` (guards against huge allocations from garbage lengths; the RESP server caps values at 1 MiB) |

---

## 3. SSTable (`tables/NNNNNN.sst`)

An SSTable is immutable once written. Records are sorted by key, with exactly
one record per key. The file has three parts, read from the **end**:

```text
offset 0                                                            end of file
┌───────────┬───────────┬─────┬───────────┬──────────────────────┬──────────┐
│  block 0  │  block 1  │ ... │  block N  │        index         │  footer  │
└───────────┴───────────┴─────┴───────────┴──────────────────────┴──────────┘
                                          ▲                      └── 16 B ──┘
                                          │                            │
                                          └──── footer.indexOffset ────┘
```

### Blocks

A block is SSTable records back to back. SSTable records have **no CRC**:
just the 16-byte header, key and value.

```text
block:
┌────────────────────────┬────────────────────────┬─────┐
│ header │ key │ value   │ header │ key │ value   │ ... │
└────────────────────────┴────────────────────────┴─────┘
```

Splitting rule (`sstable.SplitBlocks`): add records to the current block; if
the next record would push it past **4096 bytes** (`MaxBlockSize`), start a
new block first. A single record bigger than 4096 bytes gets a block of its
own.

### Index

One 16-byte entry per block, in block order:

```text
┌────────────────────────┬────────────────────────┐
│   block offset uint64  │   block size uint64    │   ← block 0
├────────────────────────┼────────────────────────┤
│   block offset uint64  │   block size uint64    │   ← block 1
├────────────────────────┼────────────────────────┤
│          ...           │          ...           │
└────────────────────────┴────────────────────────┘
```

The index does **not** store each block's first key, so a reader cannot use it
to jump to the block holding a key. `DB.Get` currently decodes the whole table.

### Footer

The last 16 bytes of the file:

```text
┌────────────────────────┬────────────────────────┐
│  index offset uint64   │   index size uint64    │
└────────────────────────┴────────────────────────┘
```

When reading, `DecodeSSTable` checks that:
`indexOffset + indexSize == fileSize − 16`, that `indexSize` is a multiple
of 16, and that every block lies before the index.

### Example

`apple = "red"` (sequence 7) and `cat` deleted (sequence 9), built into one table:

```text
offset  bytes                                            meaning
──────  ───────────────────────────────────────────────  ─────────────────────────────
                                                         ══ block 0 (0x00–0x2a) ══
0x00    00 00 00 05                                      keyLen   = 5
0x04    00 00 00 03                                      valueLen = 3
0x08    00 00 00 00 00 00 00 07                          sequence = 7
0x10    61 70 70 6c 65                                   key      = "apple"
0x15    72 65 64                                         value    = "red"
0x18    80 00 00 03                                      keyLen   = 3, TOMBSTONE
0x1c    00 00 00 00                                      valueLen = 0
0x20    00 00 00 00 00 00 00 09                          sequence = 9
0x28    63 61 74                                         key      = "cat"
                                                         ══ index (0x2b–0x3a) ══
0x2b    00 00 00 00 00 00 00 00                          block 0 offset = 0
0x33    00 00 00 00 00 00 00 2b                          block 0 size   = 43
                                                         ══ footer (0x3b–0x4a) ══
0x3b    00 00 00 00 00 00 00 2b                          index offset = 43
0x43    00 00 00 00 00 00 00 10                          index size   = 16 (1 entry)
                                                                       total: 75 bytes
```

### WAL record vs SSTable record

| | WAL record | SSTable record |
|---|---|---|
| Header | 16 bytes | 16 bytes (identical) |
| Tombstone | high bit of `keyLen` | high bit of `keyLen` |
| Checksum | CRC-32 per record | none |
| Order | arrival order | sorted by key |
| Same key twice | yes (every write is logged) | no (newest version only) |
| File structure | records only | blocks + index + footer |
| Magic number / version | none | none |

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
  "min_live_wal_id": 4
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
 1. merge (newest sequence per key wins, tombstones kept) → write 000008.sst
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

- **No SSTable checksums**: corruption inside a decodable SSTable is not
  detected.
- **No magic number or version** in any file, so a format change cannot be
  detected or migrated automatically.
- **No first key per block in the index**, so lookups read the whole table.
- **No Bloom filter**, so every table whose key range covers the key is read.
