package raftnode

import (
	"math/rand"
	"time"

	"lsm/internal/raft"
)

// newRand returns a random source for election timeouts, seeded from the
// clock and the node ID so that nodes started at the same moment still get
// different timeouts.
func newRand(id raft.NodeID) *rand.Rand {
	return rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(id)<<32))
}
