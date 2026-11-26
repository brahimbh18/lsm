package raft

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
)

// entries returns a copy of the node's log, for tests.
func (r *Raft) entries() []Entry {
	return slices.Clone(r.log)
}

// logOf builds a log from terms: logOf(1, 1, 2) is three entries with
// indexes 1..3 and terms 1, 1, 2.
func logOf(terms ...uint64) []Entry {
	log := make([]Entry, len(terms))
	for index, term := range terms {
		log[index] = Entry{Term: term, Index: uint64(index + 1), Data: fmt.Appendf(nil, "t%d-i%d", term, index+1)}
	}
	return log
}

func termsOf(log []Entry) []uint64 {
	terms := make([]uint64, len(log))
	for index, entry := range log {
		terms[index] = entry.Term
	}
	return terms
}

// appendTo delivers one AppendEntries from leader 2 to node and returns the
// single response.
func appendTo(t *testing.T, node *Raft, term, prevIndex, prevTerm uint64, entries []Entry) Message {
	t.Helper()
	err := node.Step(Message{Type: MsgAppendEntries, From: 2, To: node.id, Term: term,
		PrevLogIndex: prevIndex, PrevLogTerm: prevTerm, Entries: entries})
	if err != nil {
		t.Fatal(err)
	}
	msgs := node.sent()
	if len(msgs) != 1 || msgs[0].Type != MsgAppendEntriesResponse {
		t.Fatalf("reply = %v, want one AppendEntriesResponse", msgs)
	}
	return msgs[0]
}

func TestProposeOnlyOnLeader(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	if _, err := node.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Propose on a follower: err = %v, want %v", err, ErrNotLeader)
	}
	single := newNode(t, 1, 1)
	for single.Status().State != Leader {
		single.Tick()
	}
	// Index 1 is the no-op the leader wrote when it was elected.
	index, err := single.Propose([]byte("x"))
	if err != nil || index != 2 {
		t.Fatalf("Propose on the leader = %d, %v; want index 2", index, err)
	}
	if log := single.entries(); len(log) != 2 || log[0].Type != EntryNoop || log[1].Term != 1 || string(log[1].Data) != "x" {
		t.Fatalf("leader log = %+v, want [no-op, x]", log)
	}
}

func TestProposeCopiesData(t *testing.T) {
	node := newNode(t, 1, 1)
	for node.Status().State != Leader {
		node.Tick()
	}
	data := []byte("original")
	if _, err := node.Propose(data); err != nil {
		t.Fatal(err)
	}
	copy(data, "changed!")
	if got := string(node.entries()[1].Data); got != "original" {
		t.Fatalf("log entry changed with the caller's buffer: %q", got)
	}
}

func TestFollowerAppendsWhenPreviousEntryMatches(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 1)
	reply := appendTo(t, node, 2, 2, 1, logOf(1, 1, 2, 2)[2:])
	if !reply.Success || reply.MatchIndex != 4 {
		t.Fatalf("reply = %v, want success with MatchIndex 4", reply)
	}
	if got := termsOf(node.entries()); !slices.Equal(got, []uint64{1, 1, 2, 2}) {
		t.Fatalf("log terms = %v, want [1 1 2 2]", got)
	}
}

func TestFollowerRejectsWhenLogIsTooShort(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 1)
	reply := appendTo(t, node, 2, 5, 2, nil)
	if reply.Success || reply.ConflictTerm != 0 || reply.ConflictIndex != 3 || reply.PrevLogIndex != 5 {
		t.Fatalf("reply = %v, want reject with ConflictIndex 3 (end of log + 1) and no ConflictTerm", reply)
	}
	if got := termsOf(node.entries()); !slices.Equal(got, []uint64{1, 1}) {
		t.Fatalf("log changed on a rejected request: %v", got)
	}
}

func TestFollowerRejectsWithConflictingTermAndItsFirstIndex(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 2, 2, 2)
	// The leader says index 4 has term 3; ours has term 2, which starts at 2.
	reply := appendTo(t, node, 3, 4, 3, nil)
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("reply = %v, want reject with ConflictTerm 2, ConflictIndex 2", reply)
	}
}

func TestFollowerReplacesConflictingSuffix(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 1, 2, 2, 2) // entries 3..5 came from a leader of term 2
	// The leader of term 3 agrees up to index 2 and sends its own entry 3.
	reply := appendTo(t, node, 3, 2, 1, []Entry{{Term: 3, Index: 3, Data: []byte("new")}})
	if !reply.Success || reply.MatchIndex != 3 {
		t.Fatalf("reply = %v, want success with MatchIndex 3", reply)
	}
	log := node.entries()
	if got := termsOf(log); !slices.Equal(got, []uint64{1, 1, 3}) {
		t.Fatalf("log terms = %v, want [1 1 3]: entries 3..5 conflict and must go", got)
	}
	if string(log[2].Data) != "new" {
		t.Fatalf("entry 3 = %q, want the leader's", log[2].Data)
	}
}

func TestStaleShorterAppendDoesNotTruncateMatchingEntries(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	all := logOf(1, 1, 1)
	appendTo(t, node, 1, 0, 0, all)
	// An older, delayed request with only the first entry arrives last. Its
	// entry matches ours, so nothing may be removed.
	reply := appendTo(t, node, 1, 0, 0, all[:1])
	if !reply.Success || reply.MatchIndex != 1 {
		t.Fatalf("reply = %v, want success with MatchIndex 1 (what this request covered)", reply)
	}
	if got := len(node.entries()); got != 3 {
		t.Fatalf("log has %d entries after a stale shorter append, want 3", got)
	}
}

func TestHeartbeatFromLeaderIsAppendWithNoEntries(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leader := nw.nodes[nw.stableLeader()]
	leader.sent()
	leader.Tick()
	msgs := leader.sent()
	if len(msgs) != 2 {
		t.Fatalf("heartbeat sent %v, want one message per follower", msgs)
	}
	for _, m := range msgs {
		if m.Type != MsgAppendEntries || len(m.Entries) != 0 {
			t.Fatalf("heartbeat = %v, want an empty AppendEntries", m)
		}
	}
}

func TestLeaderReplicatesEntriesToAllFollowers(t *testing.T) {
	nw := newNetwork(t, 5, 1)
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leader := nw.nodes[nw.stableLeader()]
	for index := range 10 {
		if _, err := leader.Propose(fmt.Appendf(nil, "entry-%d", index)); err != nil {
			t.Fatal(err)
		}
	}
	nw.runUntil(50, func() bool { return nw.logsEqual() })
	if got := len(leader.entries()); got != 11 {
		t.Fatalf("leader has %d entries, want 11 (its no-op plus 10)", got)
	}
}

func TestFarBehindFollowerCatchesUpInCappedBatches(t *testing.T) {
	nw := newNetwork(t, 3, 1)
	for _, node := range nw.nodes {
		node.maxEntries = 8
	}
	nw.runUntil(100, func() bool { return nw.stableLeader() != None })
	leaderID := nw.stableLeader()
	leader := nw.nodes[leaderID]

	// One follower is away while 100 entries are written.
	var lagging NodeID = 1
	if lagging == leaderID {
		lagging = 2
	}
	var rest []NodeID
	for _, id := range nw.ids {
		if id != lagging {
			rest = append(rest, id)
		}
	}
	nw.partition([]NodeID{lagging}, rest)
	for index := range 100 {
		if _, err := leader.Propose(fmt.Appendf(nil, "entry-%d", index)); err != nil {
			t.Fatal(err)
		}
	}
	nw.runUntil(50, func() bool { return nw.logsEqual(rest...) })

	nw.heal()
	for range 50 {
		for _, m := range nw.inflight {
			if len(m.Entries) > 8 {
				t.Fatalf("message carries %d entries, cap is 8", len(m.Entries))
			}
		}
		if nw.logsEqual() {
			return
		}
		nw.round()
	}
	t.Fatalf("lagging follower did not catch up: %v", nw.statuses())
}

// TestFastBacktrackingSkipsWholeTerms sets up a follower whose last 50
// entries come from a term the leader never had. Stepping back one entry
// per rejection would take 50 round trips; skipping by term takes one.
func TestFastBacktrackingSkipsWholeTerms(t *testing.T) {
	leader := newNode(t, 1, 1, 2)
	follower := newNode(t, 2, 1, 2)
	leaderTerms := []uint64{1}
	followerTerms := []uint64{1}
	for range 50 {
		leaderTerms = append(leaderTerms, 3)
		followerTerms = append(followerTerms, 2)
	}
	leader.log, follower.log = logOf(leaderTerms...), logOf(followerTerms...)
	leader.term, follower.term = 3, 3
	leader.becomeCandidate() // term 4
	leader.becomeLeader()

	rejections := 0
	for range 100 {
		msgs := leader.sent()
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			if m.Type != MsgAppendEntries {
				continue
			}
			if err := follower.Step(m); err != nil {
				t.Fatal(err)
			}
			for _, reply := range follower.sent() {
				if !reply.Success {
					rejections++
				}
				if err := leader.Step(reply); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if got, want := termsOf(follower.entries()), termsOf(leader.entries()); !slices.Equal(got, want) {
		t.Fatalf("follower log terms = %v, want the leader's %v", got, want)
	}
	if rejections != 1 {
		t.Fatalf("%d rejections, want 1: the follower's term-2 entries should be skipped at once", rejections)
	}
}

// TestLogMatchingUnderFaults runs random clusters with lost, delayed, and
// reordered messages, changing partitions, and proposals on whichever nodes
// believe they lead (stale leaders included). After every round it checks
// the Log Matching property between every pair of nodes. Then it heals the
// network and checks that every log converges to the leader's.
func TestLogMatchingUnderFaults(t *testing.T) {
	for seed := int64(1); seed <= 100; seed++ {
		nw := newNetwork(t, 5, seed)
		nw.dropRate = 0.1
		nw.delayRate = 0.2
		proposals := 0
		for round := range 300 {
			if round%40 == 0 {
				nw.randomPartition()
			}
			for _, id := range nw.leaders() {
				if nw.rand.Intn(3) == 0 {
					proposals++
					if _, err := nw.nodes[id].Propose(fmt.Appendf(nil, "seed%d-p%d", seed, proposals)); err != nil {
						t.Fatal(err)
					}
				}
			}
			nw.round()
			if err := nw.checkLogMatching(); err != nil {
				t.Fatalf("seed %d round %d: %v", seed, round, err)
			}
		}
		// Heal, elect a stable leader, and have it write one more entry.
		// Followers can hold extra entries past the end of the leader's log
		// (written in an older term by a leader that lost power before they
		// spread). Raft leaves them until an entry of the new leader
		// conflicts with them, so logs converge only once it writes.
		nw.heal()
		nw.dropRate, nw.delayRate = 0, 0
		nw.runUntil(300, func() bool { return nw.stableLeader() != None })
		if _, err := nw.nodes[nw.stableLeader()].Propose([]byte("final")); err != nil {
			t.Fatal(err)
		}
		nw.runUntil(300, func() bool { return nw.stableLeader() != None && nw.logsEqual() })
	}
}

// TestFollowerKeepsExtraEntriesUntilTheyConflict shows the behavior the
// convergence check above depends on: entries past the end of the leader's
// log are not removed by a heartbeat, only by a conflicting new entry.
func TestFollowerKeepsExtraEntriesUntilTheyConflict(t *testing.T) {
	node := newNode(t, 1, 1, 2, 3)
	node.log = logOf(1, 1, 2, 2) // 3..4 from a term-2 leader that lost power
	if reply := appendTo(t, node, 3, 2, 1, nil); !reply.Success || reply.MatchIndex != 2 {
		t.Fatalf("heartbeat reply = %v, want success with MatchIndex 2", reply)
	}
	if got := len(node.entries()); got != 4 {
		t.Fatalf("heartbeat removed entries: %d left, want 4", got)
	}
	appendTo(t, node, 3, 2, 1, []Entry{{Term: 3, Index: 3}})
	if got := termsOf(node.entries()); !slices.Equal(got, []uint64{1, 1, 3}) {
		t.Fatalf("log terms = %v, want [1 1 3] once a new entry conflicts", got)
	}
}

// checkLogMatching verifies the Log Matching property for every pair of
// nodes: if both logs hold an entry with the same index and term, the logs
// are identical up to that index.
func (nw *network) checkLogMatching() error {
	for _, a := range nw.ids {
		for _, b := range nw.ids {
			if a >= b {
				continue
			}
			logA, logB := nw.nodes[a].entries(), nw.nodes[b].entries()
			// Find the highest index where both terms agree, then check that
			// everything up to it is identical.
			agree := 0
			for index := min(len(logA), len(logB)); index > 0; index-- {
				if logA[index-1].Term == logB[index-1].Term {
					agree = index
					break
				}
			}
			for index := range agree {
				ea, eb := logA[index], logB[index]
				if ea.Index != eb.Index || ea.Term != eb.Term || !bytes.Equal(ea.Data, eb.Data) {
					return fmt.Errorf("nodes %d and %d agree on (index %d, term %d) but differ at index %d: %+v vs %+v",
						a, b, agree, logA[agree-1].Term, index+1, ea, eb)
				}
			}
		}
	}
	return nil
}

// logsEqual reports whether the listed nodes (or all) hold identical logs.
func (nw *network) logsEqual(ids ...NodeID) bool {
	if len(ids) == 0 {
		ids = nw.ids
	}
	first := nw.nodes[ids[0]].entries()
	for _, id := range ids[1:] {
		other := nw.nodes[id].entries()
		if len(other) != len(first) {
			return false
		}
		for index := range first {
			if first[index].Term != other[index].Term || !bytes.Equal(first[index].Data, other[index].Data) {
				return false
			}
		}
	}
	return true
}

// leaderWithLog returns node 1 as leader of a 3-node group, holding a log of
// the given length, with its initial messages drained.
func leaderWithLog(t *testing.T, length int) *Raft {
	t.Helper()
	leader := newNode(t, 1, 1, 2, 3)
	terms := make([]uint64, length)
	for index := range terms {
		terms[index] = 1
	}
	leader.log = logOf(terms...)
	leader.term = 1
	leader.becomeCandidate() // term 2
	leader.becomeLeader()
	leader.sent()
	return leader
}

func TestLeaderIgnoresOutOfOrderSuccessResponses(t *testing.T) {
	leader := leaderWithLog(t, 5)
	respond := func(match uint64) {
		t.Helper()
		if err := leader.Step(Message{Type: MsgAppendEntriesResponse, From: 2, To: 1, Term: 2,
			Success: true, MatchIndex: match}); err != nil {
			t.Fatal(err)
		}
	}
	respond(5)
	respond(2) // an older response, delayed by the network
	if leader.match[2] != 5 || leader.next[2] != 6 {
		t.Fatalf("after a late older response: match=%d next=%d, want 5 and 6", leader.match[2], leader.next[2])
	}
}

func TestLeaderIgnoresStaleRejections(t *testing.T) {
	leader := leaderWithLog(t, 5)
	// The leader's current request to node 2 uses PrevLogIndex 5 (next=6).
	// A rejection of some older request with PrevLogIndex 3 must not move
	// next back again or trigger a resend.
	if err := leader.Step(Message{Type: MsgAppendEntriesResponse, From: 2, To: 1, Term: 2,
		PrevLogIndex: 3, ConflictIndex: 1}); err != nil {
		t.Fatal(err)
	}
	if leader.next[2] != 6 {
		t.Fatalf("next = %d after a stale rejection, want 6 (unchanged)", leader.next[2])
	}
	if msgs := leader.sent(); len(msgs) != 0 {
		t.Fatalf("a stale rejection triggered %v", msgs)
	}
}

// TestSentEntriesDoNotChangeWhenLeaderLogIsOverwritten: a message still in
// flight must keep the entries it was built with, even if the sender later
// loses leadership and a new leader overwrites those log positions.
func TestSentEntriesDoNotChangeWhenLeaderLogIsOverwritten(t *testing.T) {
	leader := leaderWithLog(t, 1) // term 2, log [1]
	for range 2 {
		if _, err := leader.Propose([]byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	leader.sent()
	leader.next[2] = 2 // pretend node 2 needs entries 2..3
	leader.sendAppend(2)
	inflight := leader.sent()[0]
	sent := slices.Clone(inflight.Entries)
	for index := range sent {
		sent[index].Data = bytes.Clone(sent[index].Data)
	}

	// A leader of term 3 overwrites entries 2..3 in the old leader's log.
	reply := appendTo(t, leader, 3, 1, 1, []Entry{{Term: 3, Index: 2, Data: []byte("new")}, {Term: 3, Index: 3, Data: []byte("new")}})
	if !reply.Success {
		t.Fatalf("reply = %v, want success", reply)
	}
	for index, entry := range inflight.Entries {
		if entry.Term != sent[index].Term || !bytes.Equal(entry.Data, sent[index].Data) {
			t.Fatalf("in-flight message changed: %+v, want %+v", inflight.Entries, sent)
		}
	}
}
