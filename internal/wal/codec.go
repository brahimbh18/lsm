package wal

import (
	"encoding/binary"
	"hash/crc32"

	"lsm/internal/memtable"
)

const headerSize = 16
const checksumSize = 4
const tombstoneFlag = uint32(1 << 31)

// moreFlag marks a record that is followed by more records of the same
// atomic batch. The last record of a batch, and every single write, has it
// clear. Replay applies a batch only once it has read that last record.
const moreFlag = uint32(1 << 30)

// MaxKeyLength is the largest key a WAL record can hold: the two top bits
// of the key-length field are the tombstone and batch flags.
const MaxKeyLength = int(moreFlag - 1)

func encode(entry memtable.Entry) []byte {
	return appendRecord(make([]byte, 0, headerSize+len(entry.Key)+len(entry.Value)+checksumSize), entry, false)
}

// appendRecord appends one encoded record (header, key, value, CRC) to dst.
// more sets the batch flag: another record of the same batch follows.
func appendRecord(dst []byte, entry memtable.Entry, more bool) []byte {
	start := len(dst)
	keyLength := uint32(len(entry.Key))
	if entry.Tombstone {
		keyLength |= tombstoneFlag
	}
	if more {
		keyLength |= moreFlag
	}
	dst = binary.BigEndian.AppendUint32(dst, keyLength)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(entry.Value)))
	dst = binary.BigEndian.AppendUint64(dst, entry.Seq)
	dst = append(dst, entry.Key...)
	dst = append(dst, entry.Value...)
	return binary.BigEndian.AppendUint32(dst, crc32.ChecksumIEEE(dst[start:]))
}
