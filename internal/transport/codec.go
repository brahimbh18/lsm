package transport

import (
	"encoding/binary"
	"errors"
	"fmt"

	"lsm/internal/raft"
)

// errShort is returned when a payload ends before all its fields.
var errShort = errors.New("transport: message too short")

// encodeMessage appends the binary form of one Raft message for a group:
//
//	group u64 | type u8 | from u64 | to u64 | term u64 |
//	lastLogIndex u64 | lastLogTerm u64 | flags u8 (1 granted, 2 success) |
//	prevLogIndex u64 | prevLogTerm u64 | commit u64 | matchIndex u64 |
//	conflictTerm u64 | conflictIndex u64 | readSeq u64 |
//	entry count u32 | entries (index u64, term u64, type u8, data length u32, data) |
//	snapshot present u8 | if 1: index u64, term u64, voter count u32, voters u64…,
//	                            learner count u32, learners u64…, data length u32, data
//
// All integers are big-endian.
func encodeMessage(dst []byte, group uint64, m raft.Message) []byte {
	be := binary.BigEndian
	dst = be.AppendUint64(dst, group)
	dst = append(dst, byte(m.Type))
	for _, v := range []uint64{uint64(m.From), uint64(m.To), m.Term, m.LastLogIndex, m.LastLogTerm} {
		dst = be.AppendUint64(dst, v)
	}
	var flags byte
	if m.Granted {
		flags |= 1
	}
	if m.Success {
		flags |= 2
	}
	dst = append(dst, flags)
	for _, v := range []uint64{m.PrevLogIndex, m.PrevLogTerm, m.Commit, m.MatchIndex, m.ConflictTerm, m.ConflictIndex, m.ReadSeq} {
		dst = be.AppendUint64(dst, v)
	}
	dst = be.AppendUint32(dst, uint32(len(m.Entries)))
	for _, entry := range m.Entries {
		dst = be.AppendUint64(dst, entry.Index)
		dst = be.AppendUint64(dst, entry.Term)
		dst = append(dst, byte(entry.Type))
		dst = be.AppendUint32(dst, uint32(len(entry.Data)))
		dst = append(dst, entry.Data...)
	}
	if m.Snapshot == nil {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	dst = be.AppendUint64(dst, m.Snapshot.Index)
	dst = be.AppendUint64(dst, m.Snapshot.Term)
	for _, nodes := range [][]raft.NodeID{m.Snapshot.Voters, m.Snapshot.Learners} {
		dst = be.AppendUint32(dst, uint32(len(nodes)))
		for _, id := range nodes {
			dst = be.AppendUint64(dst, uint64(id))
		}
	}
	dst = be.AppendUint32(dst, uint32(len(m.Snapshot.Data)))
	return append(dst, m.Snapshot.Data...)
}

// decoder reads fields from a payload, remembering the first error.
type decoder struct {
	data []byte
	err  error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil || len(d.data) < n {
		d.err = errShort
		return make([]byte, n)
	}
	out := d.data[:n]
	d.data = d.data[n:]
	return out
}

func (d *decoder) u64() uint64 { return binary.BigEndian.Uint64(d.take(8)) }
func (d *decoder) u32() uint32 { return binary.BigEndian.Uint32(d.take(4)) }
func (d *decoder) u8() byte    { return d.take(1)[0] }

// bytes returns a copy of the next length-prefixed byte field.
func (d *decoder) bytes(max int) []byte {
	n := d.u32()
	if d.err == nil && int64(n) > int64(max) {
		d.err = fmt.Errorf("transport: field of %d bytes exceeds the frame", n)
		return nil
	}
	if n == 0 {
		return nil
	}
	return append([]byte(nil), d.take(int(n))...)
}

// decodeMessage parses what encodeMessage wrote.
func decodeMessage(payload []byte) (uint64, raft.Message, error) {
	d := &decoder{data: payload}
	group := d.u64()
	m := raft.Message{Type: raft.MessageType(d.u8())}
	m.From, m.To = raft.NodeID(d.u64()), raft.NodeID(d.u64())
	m.Term, m.LastLogIndex, m.LastLogTerm = d.u64(), d.u64(), d.u64()
	flags := d.u8()
	m.Granted, m.Success = flags&1 != 0, flags&2 != 0
	m.PrevLogIndex, m.PrevLogTerm, m.Commit = d.u64(), d.u64(), d.u64()
	m.MatchIndex, m.ConflictTerm, m.ConflictIndex, m.ReadSeq = d.u64(), d.u64(), d.u64(), d.u64()
	count := d.u32()
	if d.err == nil && int64(count) > int64(len(payload)) {
		return 0, raft.Message{}, fmt.Errorf("transport: %d entries exceed the frame", count)
	}
	for range count {
		entry := raft.Entry{Index: d.u64(), Term: d.u64(), Type: raft.EntryType(d.u8())}
		entry.Data = d.bytes(len(payload))
		if d.err != nil {
			break
		}
		m.Entries = append(m.Entries, entry)
	}
	if d.u8() == 1 {
		m.Snapshot = &raft.Snapshot{Index: d.u64(), Term: d.u64()}
		for _, nodes := range []*[]raft.NodeID{&m.Snapshot.Voters, &m.Snapshot.Learners} {
			count := d.u32()
			if d.err == nil && int64(count)*8 > int64(len(payload)) {
				return 0, raft.Message{}, errShort
			}
			for range count {
				*nodes = append(*nodes, raft.NodeID(d.u64()))
			}
		}
		m.Snapshot.Data = d.bytes(len(payload))
	}
	if d.err != nil {
		return 0, raft.Message{}, d.err
	}
	if len(d.data) != 0 {
		return 0, raft.Message{}, fmt.Errorf("transport: %d trailing bytes", len(d.data))
	}
	return group, m, nil
}
