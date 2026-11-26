// Package filter implements binary fuse filters (Graf and Lemire, "Binary
// Fuse Filters: Fast and Smaller Than Xor Filters", Journal of Experimental
// Algorithmics, 2022) for SSTable key sets.
//
// A filter answers "might this key be in the set?". It never says no for a
// key that is in the set (no false negatives) and says yes for about 1 in 256
// keys that are not (8-bit fingerprints, a 0.39% false-positive rate), using
// about 9 bits per key for large sets. It is built once from a fixed key set
// and cannot be updated, which suits immutable SSTables.
//
// How it works: the filter is an array of 8-bit fingerprints divided into
// equal segments. Each key hashes to three slots in three consecutive
// segments, and the array is filled so that, for every key in the set, the
// XOR of its three slots equals the key's fingerprint. A lookup reads the
// three slots and compares. Construction "peels" the keys: it repeatedly
// finds a slot used by only one remaining key, which fixes that key's last
// free slot, then assigns fingerprints in reverse peeling order.
package filter

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
)

// ErrCorrupt is returned when encoded filter data is malformed.
var ErrCorrupt = errors.New("corrupt filter")

const (
	maxSegmentLength = 1 << 18
	// encodedHeaderSize is seed (8) + segment length (4) + segment count (4).
	encodedHeaderSize = 16
)

// Filter is a binary fuse filter with 8-bit fingerprints and three hashes.
type Filter struct {
	seed               uint64
	segmentLength      uint32
	segmentLengthMask  uint32
	segmentCount       uint32
	segmentCountLength uint32
	fingerprints       []uint8
}

// KeyHash returns the 64-bit hash of key that filters are built from. It is
// part of the on-disk format: FNV-1a over the key bytes. Filters mix it with
// their own seed before use, so FNV's weak distribution does not matter.
func KeyHash(key []byte) uint64 {
	hash := uint64(14695981039346656037)
	for _, b := range key {
		hash ^= uint64(b)
		hash *= 1099511628211
	}
	return hash
}

// Build returns a filter for the given key hashes (from KeyHash). The slice
// is sorted and deduplicated in place.
func Build(hashes []uint64) *Filter {
	slices.Sort(hashes)
	hashes = slices.Compact(hashes)
	if len(hashes) == 0 {
		return &Filter{}
	}
	segmentLength, segmentCount := parameters(len(hashes))
	seedState := uint64(0x9e3779b97f4a7c15)
	for attempt := 1; ; attempt++ {
		// Construction fails with small probability for a given seed; retry
		// with a new seed, and grow the array if it keeps failing.
		if attempt%10 == 0 {
			segmentCount++
		}
		filter := newFilter(splitmix64(&seedState), segmentLength, segmentCount)
		filter.fingerprints = make([]uint8, (segmentCount+2)*segmentLength)
		if filter.populate(hashes) {
			return filter
		}
	}
}

// Contains reports whether the key with hash keyHash (from KeyHash) may be
// in the set. False means it is definitely not.
func (f *Filter) Contains(keyHash uint64) bool {
	if len(f.fingerprints) == 0 {
		return false
	}
	hash := mix(keyHash, f.seed)
	h0, h1, h2 := f.positions(hash)
	return fingerprint(hash) == f.fingerprints[h0]^f.fingerprints[h1]^f.fingerprints[h2]
}

// SizeBytes returns the encoded size of the filter.
func (f *Filter) SizeBytes() int {
	return encodedHeaderSize + len(f.fingerprints)
}

// AppendTo appends the encoded filter: seed (uint64), segment length
// (uint32), segment count (uint32), then the fingerprints. All integers are
// big-endian. An empty filter has a zero segment count and no fingerprints.
func (f *Filter) AppendTo(dst []byte) []byte {
	dst = binary.BigEndian.AppendUint64(dst, f.seed)
	dst = binary.BigEndian.AppendUint32(dst, f.segmentLength)
	dst = binary.BigEndian.AppendUint32(dst, f.segmentCount)
	return append(dst, f.fingerprints...)
}

// Decode parses an encoded filter. The returned filter keeps a reference to
// data.
func Decode(data []byte) (*Filter, error) {
	if len(data) < encodedHeaderSize {
		return nil, ErrCorrupt
	}
	seed := binary.BigEndian.Uint64(data[0:8])
	segmentLength := binary.BigEndian.Uint32(data[8:12])
	segmentCount := binary.BigEndian.Uint32(data[12:16])
	fingerprints := data[encodedHeaderSize:]
	if segmentCount == 0 {
		if len(fingerprints) != 0 {
			return nil, ErrCorrupt
		}
		return &Filter{}, nil
	}
	if segmentLength == 0 || segmentLength > maxSegmentLength || segmentLength&(segmentLength-1) != 0 ||
		uint64(len(fingerprints)) != (uint64(segmentCount)+2)*uint64(segmentLength) {
		return nil, ErrCorrupt
	}
	filter := newFilter(seed, segmentLength, segmentCount)
	filter.fingerprints = fingerprints
	return filter, nil
}

// newFilter returns a filter with the given parameters and no fingerprint
// array: Build allocates one, and Decode uses the encoded bytes.
func newFilter(seed uint64, segmentLength, segmentCount uint32) *Filter {
	return &Filter{
		seed:               seed,
		segmentLength:      segmentLength,
		segmentLengthMask:  segmentLength - 1,
		segmentCount:       segmentCount,
		segmentCountLength: segmentCount * segmentLength,
	}
}

// parameters returns the segment length and count for n keys, using the
// formulas from the paper for three hashes: segments grow slowly with n, and
// the array holds about 1.125 n slots for large n (more for small n, where
// construction needs extra room to succeed).
func parameters(n int) (segmentLength, segmentCount uint32) {
	length := 1 << int(math.Floor(math.Log(float64(n))/math.Log(3.33)+2.25))
	segmentLength = uint32(min(length, maxSegmentLength))
	sizeFactor := 2.0
	if n > 1 {
		sizeFactor = math.Max(1.125, 0.875+0.25*math.Log(1e6)/math.Log(float64(n)))
	}
	capacity := uint32(math.Round(float64(n) * sizeFactor))
	count := int((capacity+segmentLength-1)/segmentLength) - 2
	return segmentLength, uint32(max(count, 1))
}

// populate tries to fill the fingerprints for hashes with the filter's seed.
// It returns false if peeling gets stuck, in which case the caller retries.
func (f *Filter) populate(keyHashes []uint64) bool {
	size := len(f.fingerprints)
	count := make([]uint32, size)
	xorHash := make([]uint64, size)
	for _, keyHash := range keyHashes {
		hash := mix(keyHash, f.seed)
		h0, h1, h2 := f.positions(hash)
		for _, slot := range [3]uint32{h0, h1, h2} {
			count[slot]++
			xorHash[slot] ^= hash
		}
	}

	// Peel: a slot used by exactly one key determines that key; remove the
	// key from its slots, which may leave other slots with a single key.
	queue := make([]uint32, 0, size)
	for slot, used := range count {
		if used == 1 {
			queue = append(queue, uint32(slot))
		}
	}
	type peeled struct {
		hash uint64
		slot uint32
	}
	stack := make([]peeled, 0, len(keyHashes))
	for len(queue) > 0 {
		slot := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		if count[slot] != 1 {
			continue
		}
		hash := xorHash[slot]
		stack = append(stack, peeled{hash: hash, slot: slot})
		h0, h1, h2 := f.positions(hash)
		for _, other := range [3]uint32{h0, h1, h2} {
			count[other]--
			xorHash[other] ^= hash
			if count[other] == 1 {
				queue = append(queue, other)
			}
		}
	}
	if len(stack) != len(keyHashes) {
		return false
	}

	// Assign in reverse order: each key's peeled slot is the last of its
	// three slots to be set, so it can make the XOR equal the fingerprint.
	for index := len(stack) - 1; index >= 0; index-- {
		entry := stack[index]
		h0, h1, h2 := f.positions(entry.hash)
		f.fingerprints[entry.slot] = 0
		f.fingerprints[entry.slot] = fingerprint(entry.hash) ^ f.fingerprints[h0] ^ f.fingerprints[h1] ^ f.fingerprints[h2]
	}
	return true
}

// positions maps a mixed hash to one slot in each of three consecutive
// segments: the first segment is chosen by the high bits, and the low bits
// pick the offset inside the next two segments.
func (f *Filter) positions(hash uint64) (uint32, uint32, uint32) {
	high, _ := bits.Mul64(hash, uint64(f.segmentCountLength))
	h0 := uint32(high)
	h1 := h0 + f.segmentLength
	h2 := h1 + f.segmentLength
	h1 ^= uint32(hash>>18) & f.segmentLengthMask
	h2 ^= uint32(hash) & f.segmentLengthMask
	return h0, h1, h2
}

func fingerprint(hash uint64) uint8 {
	return uint8(hash ^ (hash >> 32))
}

// mix combines a key hash with the filter seed (the MurmurHash3 finalizer).
func mix(keyHash, seed uint64) uint64 {
	hash := keyHash + seed
	hash ^= hash >> 33
	hash *= 0xff51afd7ed558ccd
	hash ^= hash >> 33
	hash *= 0xc4ceb9fe1a85ec53
	hash ^= hash >> 33
	return hash
}

func splitmix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
