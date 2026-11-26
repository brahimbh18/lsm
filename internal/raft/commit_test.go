package raft

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

func TestSingleNodeCommitsAndAppliesImmediately(t *testing.T) {
	node := newNode(t, 1, 1)
	for node.Status().State != Leader {
		node.Tick()
	}
	if _, err := node.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	applied := node.committed()
	if len(applied) != 2 || applied[0].Type != EntryNoop || string(applied[1].Data) != "x" {
		t.Fatalf("CommittedEntries() = %+v, want [no-op, x]", applied)
	}
	if again := node.committed(); len(again) != 0 {
		t.Fatalf("entries handed out twice: %+v", again)
	}
	if status := node.Status(); status.Commit != 2 || status.Applied != 2 {
		t.Fatalf("Status() = %+v, want commit and applied 2", status)
	}
}

func TestNewLeaderCommitsItsNoop(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	nw.runUntil(20, func() bool {
		for _, node := range nw.nodes {
			if node.Status().Commit != 1 {
				return false
			}
		}
		return true
	})
	for _, id := range nw.ids {
		if applied := nw.takeApplied(id); len(applied) != 1 || applied[0].Type != EntryNoop {
			t.Fatalf("node %d applied %+v, want the leader's no-op", id, applied)
		}
	}
}

func TestEntryCommitsOnlyWithMajority(t *testing.T) {
	nw := newNetwork(t, 5, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leaderID := nw.stableLeader()
	leader := nw.nodes[leaderID]
	nw.runUntil(20, func() bool { return leader.Status().Commit == 1 })

	// The leader and one follower are cut off from the other three: two of
	// five is not a majority, so nothing it proposes can commit.
	other := NodeID(1)
	if other == leaderID {
		other = 2
	}
	var rest []NodeID
	for _, id := range nw.ids {
		if id != leaderID && id != other {
			rest = append(rest, id)
		}
	}
	nw.partition([]NodeID{leaderID, other}, rest)
	index, err := leader.Propose([]byte("minority"))
	if err != nil {
		t.Fatal(err)
	}
	for range 30 {
		nw.round()
	}
	if commit := leader.Status().Commit; commit >= index {
		t.Fatalf("commit = %d with only 2 of 5 nodes holding entry %d", commit, index)
	}
	if got := len(nw.nodes[other].entries()); uint64(got) < index {
		t.Fatalf("follower in the minority did not even receive the entry")
	}
}

// TestLeaderCommitsOnlyCurrentTermEntriesByCounting is the rule from the
// paper's figure 8: an entry from an earlier term stored on a majority is
// still not committed by counting, because a later leader could overwrite
// it. It commits only together with an entry of the current term.
func TestLeaderCommitsOnlyCurrentTermEntriesByCounting(t *testing.T) {
	leader := newNode(t, 1, 1, 2, 3, 4, 5)
	leader.log = logOf(1, 2) // entry 2 is from term 2
	leader.term = 3
	leader.becomeCandidate() // term 4
	leader.becomeLeader()    // appends its no-op at index 3, term 4
	leader.sent()

	ack := func(peer NodeID, match uint64) {
		t.Helper()
		if err := leader.Step(Message{Type: MsgAppendEntriesResponse, From: peer, To: 1, Term: 4,
			Success: true, MatchIndex: match}); err != nil {
			t.Fatal(err)
		}
	}
	// Nodes 1, 2, 3 (a majority of 5) hold entry 2, but it is from term 2.
	ack(2, 2)
	ack(3, 2)
	if commit := leader.Status().Commit; commit != 0 {
		t.Fatalf("commit = %d: entry 2 is from an earlier term and must not commit by counting", commit)
	}
	// Once the term-4 no-op is on a majority, it commits, and so does
	// everything before it.
	ack(2, 3)
	ack(3, 3)
	if commit := leader.Status().Commit; commit != 3 {
		t.Fatalf("commit = %d, want 3", commit)
	}
}

func TestFollowerCommitStopsAtWhatTheRequestMatched(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 2, 2) // entries 2..3 are stale leftovers from term 2
	// The leader (term 3) has committed up to 3 in its own log, but this
	// heartbeat only proves that our entry 1 matches.
	if err := node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 3,
		PrevLogIndex: 1, PrevLogTerm: 1, Commit: 3}); err != nil {
		t.Fatal(err)
	}
	if commit := node.Status().Commit; commit != 1 {
		t.Fatalf("commit = %d, want 1: entries past the matched prefix may be stale", commit)
	}
}

func TestFollowerCommitNeverDecreases(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	entries := logOf(1, 1, 1)
	appendTo(t, node, 1, 0, 0, entries) // no commit yet
	node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 1,
		PrevLogIndex: 3, PrevLogTerm: 1, Commit: 3})
	node.sent()
	// A delayed older request with a lower commit index arrives.
	node.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 1,
		PrevLogIndex: 0, PrevLogTerm: 0, Entries: entries[:1], Commit: 1})
	node.sent()
	if commit := node.Status().Commit; commit != 3 {
		t.Fatalf("commit = %d after a stale request, want 3", commit)
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	for _, test := range []struct {
		name                string
		lastIndex, lastTerm uint64
		grant               bool
	}{
		{"later last term, shorter log", 1, 3, true},
		{"same last term, longer log", 5, 2, true},
		{"same last term, same length", 3, 2, true},
		{"same last term, shorter log", 2, 2, false},
		{"earlier last term, longer log", 9, 1, false},
		{"empty log", 0, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			voter := newNode(t, 1, 1, 2, 3)
			voter.log = logOf(1, 2, 2) // ends at (3, 2)
			voter.term = 2
			if err := voter.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 3,
				LastLogIndex: test.lastIndex, LastLogTerm: test.lastTerm}); err != nil {
				t.Fatal(err)
			}
			reply := voter.sent()[0]
			if reply.Granted != test.grant {
				t.Fatalf("Granted = %t, want %t", reply.Granted, test.grant)
			}
		})
	}
}

// TestSafetyUnderFaults runs random clusters with lost, delayed, and
// reordered messages, changing partitions, and proposals on every node that
// believes it leads. After every round it applies each node's newly
// committed entries and checks Raft's two central guarantees:
//
//   - State Machine Safety: no two nodes ever apply different entries at
//     the same index.
//   - Leader Completeness: every leader's log holds every entry committed so
//     far, so no leader can overwrite a committed entry.
//
// Afterwards it heals the network and checks that every node applies every
// entry the final leader committed.
func TestSafetyUnderFaults(t *testing.T) {
	for _, size := range []int{3, 4, 5} {
		for seed := int64(1); seed <= 60; seed++ {
			nw := newNetwork(t, size, seed)
			nw.dropRate, nw.delayRate = 0.1, 0.2
			committed := newCommitLog()
			proposals := 0
			for round := range 300 {
				if round%40 == 0 {
					nw.randomPartition()
				}
				for _, id := range nw.leaders() {
					if nw.rand.Intn(3) == 0 {
						proposals++
						if _, err := nw.nodes[id].Propose(fmt.Appendf(nil, "p%d", proposals)); err != nil {
							t.Fatal(err)
						}
					}
				}
				nw.round()
				if err := committed.check(nw); err != nil {
					t.Fatalf("size %d seed %d round %d: %v", size, seed, round, err)
				}
			}
			nw.heal()
			nw.dropRate, nw.delayRate = 0, 0
			nw.runUntil(300, func() bool {
				leader := nw.stableLeader()
				if leader == None {
					return false
				}
				last := nw.nodes[leader].Status().LastIndex
				for _, node := range nw.nodes {
					if node.Status().Commit != last {
						return false
					}
				}
				return true
			})
			if err := committed.check(nw); err != nil {
				t.Fatalf("size %d seed %d after healing: %v", size, seed, err)
			}
		}
	}
}

// commitLog records, for every index, the entry any node applied there and
// the term in which it was first seen committed.
type commitLog struct {
	byIndex map[uint64]Entry
	// seenInTerm[i] is the term of the first node seen applying entry i.
	// The entry was committed in that term or earlier, so every leader of a
	// later term must hold it (Leader Completeness). A stale leader of an
	// older or equal term, cut off before the commit, may lack it.
	seenInTerm map[uint64]uint64
}

func newCommitLog() *commitLog {
	return &commitLog{byIndex: make(map[uint64]Entry), seenInTerm: make(map[uint64]uint64)}
}

func (c *commitLog) check(nw *network) error {
	for _, id := range nw.ids {
		node := nw.nodes[id]
		for _, entry := range nw.takeApplied(id) {
			if previous, ok := c.byIndex[entry.Index]; ok {
				if previous.Term != entry.Term || !bytes.Equal(previous.Data, entry.Data) {
					return fmt.Errorf("State Machine Safety violated: index %d applied as %+v and as %+v (node %d)",
						entry.Index, previous, entry, id)
				}
			} else {
				c.byIndex[entry.Index] = entry
				c.seenInTerm[entry.Index] = node.Status().Term
			}
		}
	}
	for _, id := range nw.leaders() {
		leader := nw.nodes[id]
		term := leader.Status().Term
		for index, want := range c.byIndex {
			if term <= c.seenInTerm[index] {
				continue
			}
			if index <= leader.snapIndex {
				continue // compacted: the leader applied it, so it holds it in its snapshot
			}
			if index > leader.lastIndex() {
				return fmt.Errorf("Leader Completeness violated: leader %d (term %d) lacks entry %d committed by term %d",
					id, term, index, c.seenInTerm[index])
			}
			if got := leader.log[index-leader.snapIndex-1]; got.Term != want.Term || !bytes.Equal(got.Data, want.Data) {
				return fmt.Errorf("Leader Completeness violated: leader %d has %+v at committed index %d, want %+v",
					id, got, index, want)
			}
		}
	}
	return nil
}

// TestFigure8CommittedEntryIsNeverOverwritten replays the scenario of the
// paper's figure 8, message by message. It shows why a leader must not
// commit an entry from an earlier term just because a majority stores it.
//
//	      index: 1  2              (t = term of the entry)
//	  S1, S2:   t1 t2   S1 led term 2 and sent entry 2 to S2, then crashed
//	  S3, S4:   t1
//	  S5:       t1 t3   S5 led term 3, wrote its own entry 2, then crashed
//
//	(c) S1 comes back and wins term 4 (votes from S2, S3). It copies its old
//	    entry 2 to S3, so 3 of 5 nodes hold it, and then S1 crashes before
//	    anything of term 4 reaches a majority.
//	(d) S5 comes back and wins term 5 (votes from S2, S3, S4: its last entry
//	    has term 3, later than their term 2). It overwrites entry 2 everywhere
//	    with its own term-3 entry.
//
// If S1 had committed entry 2 in (c) by counting copies, (d) would replace
// a committed entry: two different entries committed at index 2.
func TestFigure8CommittedEntryIsNeverOverwritten(t *testing.T) {
	ids := []NodeID{1, 2, 3, 4, 5}
	nodes := make(map[NodeID]*Raft)
	committed := make(map[NodeID][]Entry)
	start := func(id NodeID, term uint64, logTerms ...uint64) {
		node := newNode(t, id, ids...)
		node.log, node.term = logOf(logTerms...), term
		node.maxEntries = 1 // one entry per message, so we can stop in between
		nodes[id] = node
	}
	start(1, 3, 1, 2)
	start(2, 3, 1, 2)
	start(3, 3, 1)
	start(4, 3, 1)
	start(5, 3, 1, 3)

	// deliver passes messages one at a time, first in first out, among the
	// running nodes, until stop returns true or nothing is left to deliver.
	var queue []Message
	deliver := func(up []NodeID, stop func() bool) {
		t.Helper()
		running := func(id NodeID) bool { return slices.Contains(up, id) }
		for {
			for _, id := range up {
				rd := nodes[id].Ready()
				committed[id] = append(committed[id], rd.CommittedEntries...)
				queue = append(queue, rd.Messages...)
			}
			if stop() || len(queue) == 0 {
				return
			}
			m := queue[0]
			queue = queue[1:]
			if running(m.From) && running(m.To) {
				if err := nodes[m.To].Step(m); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	// (c) S1 wins term 4 and copies entry 2 to S3; stop right after S1 hears
	// that S3 has it, then crash S1 (drop everything still in flight).
	nodes[1].campaign()
	deliver([]NodeID{1, 2, 3}, func() bool {
		return nodes[1].Status().State == Leader && nodes[1].match[3] >= 2
	})
	queue = nil
	s1Committed := committed[1]

	// (d) S5 restarts, campaigns twice (terms 4 and 5; it needs a term
	// above S1's), wins with S2, S3, S4, and replicates its log.
	nodes[5].term = 4
	nodes[5].campaign()
	deliver([]NodeID{2, 3, 4, 5}, func() bool { return false })
	if nodes[5].Status().State != Leader || nodes[5].Status().Commit < 3 {
		t.Fatalf("S5 should lead term 5 and commit its no-op: %+v", nodes[5].Status())
	}

	// Whatever S1 committed must match what the rest of the cluster committed.
	for _, id := range []NodeID{2, 3, 4, 5} {
		for _, mine := range s1Committed {
			for _, theirs := range committed[id] {
				if theirs.Index == mine.Index && theirs.Term != mine.Term {
					t.Fatalf("figure 8: S1 committed entry %d from term %d, but S%d later committed term %d there",
						mine.Index, mine.Term, id, theirs.Term)
				}
			}
		}
	}
	if commit := nodes[1].Status().Commit; commit >= 2 {
		t.Fatalf("S1 committed up to %d in term 4 by counting copies of a term-2 entry", commit)
	}
}
