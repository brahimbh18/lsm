package wal

import (
	"encoding/binary"
	"hash/crc32"

	"lsm/internal/memtable"
)

const headerSize = 16
const checksumSize = 4
const tombstoneFlag = uint32(1 << 31)

func encode(entry memtable.Entry) []byte {
	return appendRecord(make([]byte, 0, headerSize+len(entry.Key)+len(entry.Value)+checksumSize), entry)
}

// appendRecord appends one encoded record (header, key, value, CRC) to dst.
func appendRecord(dst []byte, entry memtable.Entry) []byte {
	start := len(dst)
	keyLength := uint32(len(entry.Key))
	if entry.Tombstone {
		keyLength |= tombstoneFlag
	}
	dst = binary.BigEndian.AppendUint32(dst, keyLength)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(entry.Value)))
	dst = binary.BigEndian.AppendUint64(dst, entry.Seq)
	dst = append(dst, entry.Key...)
	dst = append(dst, entry.Value...)
	return binary.BigEndian.AppendUint32(dst, crc32.ChecksumIEEE(dst[start:]))
}
