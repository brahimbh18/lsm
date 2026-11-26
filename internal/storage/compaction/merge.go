package compaction

import (
	"bytes"
	"container/heap"
	"errors"

	"lsm/internal/memtable"
	"lsm/internal/storage/sstable"
)

var ErrNilSSTable = errors.New("nil SSTable")

// SSTableMeta contains the information needed by a level picker. It is
// intentionally independent of filenames so it can later be persisted in a
// manifest.
type SSTableMeta struct {
	ID       uint64
	Level    int
	Size     uint64
	Smallest []byte
	Largest  []byte
}

func (m SSTableMeta) Overlaps(smallest, largest []byte) bool {
	return bytes.Compare(m.Largest, smallest) >= 0 && bytes.Compare(m.Smallest, largest) <= 0
}

// SelectCompaction returns the input files for a level compaction. L0 selects
// all files because L0 ranges may overlap; higher levels select the first file
// and every overlapping file in the next level.
func SelectCompaction(level int, source, next []SSTableMeta) (selected, overlapping []SSTableMeta) {
	if len(source) == 0 {
		return nil, nil
	}
	if level == 0 {
		selected = append(selected, source...)
	} else {
		selected = append(selected, source[0])
	}
	smallest, largest := selected[0].Smallest, selected[0].Largest
	for _, table := range selected[1:] {
		if bytes.Compare(table.Smallest, smallest) < 0 {
			smallest = table.Smallest
		}
		if bytes.Compare(table.Largest, largest) > 0 {
			largest = table.Largest
		}
	}
	for _, table := range next {
		if table.Overlaps(smallest, largest) {
			overlapping = append(overlapping, table)
		}
	}
	return selected, overlapping
}

// Merge streams the union of sorted inputs into w in key order. When several
// inputs hold the same key, only the entry with the highest sequence is
// written. If that entry is a tombstone it is written too, unless
// dropTombstones is set: that is only safe when the output goes to the
// bottommost level, where no older version of the key can exist below it.
// Memory use is one block per input plus the writer's block, independent of
// how large the inputs are.
func Merge(w Sink, dropTombstones bool, inputs ...*sstable.Iterator) error {
	queue := make(mergeQueue, 0, len(inputs))
	for _, input := range inputs {
		if input.Next() {
			queue = append(queue, input)
		} else if err := input.Err(); err != nil {
			return err
		}
	}
	heap.Init(&queue)
	same := make([]*sstable.Iterator, 0, len(inputs))
	for queue.Len() > 0 {
		// The queue orders by key, then by descending sequence, so the head
		// is the newest version of the smallest key.
		newest := heap.Pop(&queue).(*sstable.Iterator)
		if !newest.Entry().Tombstone || !dropTombstones {
			if err := w.Add(newest.Entry()); err != nil {
				return err
			}
		}
		// Pop older versions of the same key before advancing anything: an
		// iterator's entry is only valid until its next call to Next.
		same = append(same[:0], newest)
		for queue.Len() > 0 && bytes.Equal(queue[0].Entry().Key, newest.Entry().Key) {
			same = append(same, heap.Pop(&queue).(*sstable.Iterator))
		}
		for _, input := range same {
			if input.Next() {
				heap.Push(&queue, input)
			} else if err := input.Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

// Sink receives merged entries in key order. An *sstable.Writer is a Sink;
// the engine also uses one that splits output across several files.
type Sink interface {
	Add(memtable.Entry) error
}

// mergeQueue is a min-heap of iterators ordered by current key, with the
// highest sequence first among equal keys.
type mergeQueue []*sstable.Iterator

func (q mergeQueue) Len() int { return len(q) }
func (q mergeQueue) Less(i, j int) bool {
	left, right := q[i].Entry(), q[j].Entry()
	if comparison := bytes.Compare(left.Key, right.Key); comparison != 0 {
		return comparison < 0
	}
	return left.Seq > right.Seq
}
func (q mergeQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *mergeQueue) Push(x any)   { *q = append(*q, x.(*sstable.Iterator)) }
func (q *mergeQueue) Pop() any {
	old := *q
	last := old[len(old)-1]
	*q = old[:len(old)-1]
	return last
}

// CompactSSTables merges in-memory SSTables into a new in-memory SSTable.
// The engine streams files through Merge instead; this is for callers that
// already hold tables in memory.
func CompactSSTables(tables ...*sstable.SSTable) (*sstable.SSTable, error) {
	inputs := make([]*sstable.Iterator, 0, len(tables))
	size := 0
	for _, table := range tables {
		if table == nil {
			return nil, ErrNilSSTable
		}
		reader, err := sstable.NewReader(bytes.NewReader(table.Data), int64(len(table.Data)))
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, reader.Iter())
		size += len(table.Data)
	}
	var buffer bytes.Buffer
	buffer.Grow(size)
	writer := sstable.NewWriter(&buffer)
	if err := Merge(writer, false, inputs...); err != nil {
		return nil, err
	}
	if _, err := writer.Finish(); err != nil {
		return nil, err
	}
	return &sstable.SSTable{Data: buffer.Bytes()}, nil
}
