// Package kv is the replicated key-value state machine: it applies committed
// Raft entries to an engine.DB.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is one operation inside a command.
type Op struct {
	Delete bool
	Key    []byte
	Value  []byte
}

// Command is what one Raft entry carries: operations applied atomically.
type Command struct {
	Ops []Op
}

const (
	opPut    = 1
	opDelete = 2
)

var errBadCommand = errors.New("kv: malformed command")

// Encode serializes a command:
//
//	op count u32, then per op: kind u8 (1 put, 2 delete) | key length u32 | key |
//	value length u32 | value (puts only)
func (c Command) Encode() []byte {
	var out []byte
	out = binary.BigEndian.AppendUint32(out, uint32(len(c.Ops)))
	for _, op := range c.Ops {
		kind := byte(opPut)
		if op.Delete {
			kind = opDelete
		}
		out = append(out, kind)
		out = binary.BigEndian.AppendUint32(out, uint32(len(op.Key)))
		out = append(out, op.Key...)
		if !op.Delete {
			out = binary.BigEndian.AppendUint32(out, uint32(len(op.Value)))
			out = append(out, op.Value...)
		}
	}
	return out
}

// DecodeCommand parses what Encode wrote.
func DecodeCommand(data []byte) (Command, error) {
	take := func(n uint64) ([]byte, error) {
		if uint64(len(data)) < n {
			return nil, errBadCommand
		}
		out := data[:n]
		data = data[n:]
		return out, nil
	}
	length := func() (uint64, error) {
		raw, err := take(4)
		if err != nil {
			return 0, err
		}
		return uint64(binary.BigEndian.Uint32(raw)), nil
	}
	count, err := length()
	if err != nil {
		return Command{}, err
	}
	if count > uint64(len(data)) {
		return Command{}, errBadCommand
	}
	command := Command{Ops: make([]Op, 0, count)}
	for range count {
		kind, err := take(1)
		if err != nil {
			return Command{}, err
		}
		keyLength, err := length()
		if err != nil {
			return Command{}, err
		}
		key, err := take(keyLength)
		if err != nil {
			return Command{}, err
		}
		op := Op{Key: append([]byte(nil), key...)}
		switch kind[0] {
		case opDelete:
			op.Delete = true
		case opPut:
			valueLength, err := length()
			if err != nil {
				return Command{}, err
			}
			value, err := take(valueLength)
			if err != nil {
				return Command{}, err
			}
			op.Value = append([]byte{}, value...)
		default:
			return Command{}, fmt.Errorf("%w: op kind %d", errBadCommand, kind[0])
		}
		command.Ops = append(command.Ops, op)
	}
	if len(data) != 0 {
		return Command{}, errBadCommand
	}
	return command, nil
}
