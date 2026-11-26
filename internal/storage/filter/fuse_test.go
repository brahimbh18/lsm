package filter

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func randomHashes(random *rand.Rand, n int) []uint64 {
	hashes := make([]uint64, n)
	for index := range hashes {
		hashes[index] = KeyHash(fmt.Appendf(nil, "key-%d-%d", index, random.Int63()))
	}
	return hashes
}

func TestNoFalseNegatives(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	for _, n := range []int{0, 1, 2, 3, 5, 10, 31, 100, 1000, 10_000, 100_000} {
		hashes := randomHashes(random, n)
		filter := Build(append([]uint64(nil), hashes...))
		for _, hash := range hashes {
			if !filter.Contains(hash) {
				t.Fatalf("n=%d: key in the set reported absent", n)
			}
		}
	}
}

func TestFalsePositiveRateAndSize(t *testing.T) {
	random := rand.New(rand.NewSource(2))
	const n = 1_000_000
	filter := Build(randomHashes(random, n))
	falsePositives := 0
	const probes = 1_000_000
	for index := range probes {
		if filter.Contains(KeyHash(fmt.Appendf(nil, "absent-%d", index))) {
			falsePositives++
		}
	}
	rate := float64(falsePositives) / probes
	bitsPerKey := float64(filter.SizeBytes()*8) / n
	t.Logf("n=%d: false-positive rate %.3f%%, %.2f bits per key", n, rate*100, bitsPerKey)
	if rate > 0.005 {
		t.Fatalf("false-positive rate %.3f%%, want about 0.39%%", rate*100)
	}
	if bitsPerKey > 9.5 {
		t.Fatalf("%.2f bits per key, want about 9", bitsPerKey)
	}
}

func TestDuplicateHashesAreHandled(t *testing.T) {
	hashes := []uint64{7, 7, 7, 42, 42, 1}
	filter := Build(hashes)
	for _, hash := range []uint64{7, 42, 1} {
		if !filter.Contains(hash) {
			t.Fatalf("hash %d reported absent", hash)
		}
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	random := rand.New(rand.NewSource(3))
	for _, n := range []int{0, 1, 500} {
		hashes := randomHashes(random, n)
		filter := Build(append([]uint64(nil), hashes...))
		encoded := filter.AppendTo(nil)
		if len(encoded) != filter.SizeBytes() {
			t.Fatalf("n=%d: encoded %d bytes, SizeBytes %d", n, len(encoded), filter.SizeBytes())
		}
		decoded, err := Decode(encoded)
		if err != nil {
			t.Fatalf("n=%d: Decode() error = %v", n, err)
		}
		for _, hash := range hashes {
			if !decoded.Contains(hash) {
				t.Fatalf("n=%d: decoded filter lost a key", n)
			}
		}
		if n == 0 && decoded.Contains(12345) {
			t.Fatal("empty filter reported a key present")
		}
	}
	encoded := Build(randomHashes(random, 100)).AppendTo(nil)
	for name, data := range map[string][]byte{
		"too short":       encoded[:10],
		"truncated array": encoded[:len(encoded)-1],
		"bad length":      append(append([]byte(nil), encoded[:8]...), append([]byte{0, 0, 0, 3}, encoded[12:]...)...),
	} {
		if _, err := Decode(data); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: Decode() error = %v, want %v", name, err, ErrCorrupt)
		}
	}
}

func BenchmarkContains(b *testing.B) {
	random := rand.New(rand.NewSource(4))
	filter := Build(randomHashes(random, 1_000_000))
	probes := randomHashes(random, 1024)
	index := 0
	for b.Loop() {
		filter.Contains(probes[index&1023])
		index++
	}
}
