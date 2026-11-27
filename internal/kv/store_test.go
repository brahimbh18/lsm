package kv

import "testing"

func TestMemberContextWithAndWithoutPublicAddress(t *testing.T) {
	for _, test := range []struct {
		raftAddr, clientAddr, publicAddr string
	}{{"r:1", "c:1", ""}, {"r:1", "c:1", "lb.example:6380"}} {
		raftAddr, clientAddr, publicAddr, ok := ParseMemberContext(MemberContext(test.raftAddr, test.clientAddr, test.publicAddr))
		if !ok || raftAddr != test.raftAddr || clientAddr != test.clientAddr || publicAddr != test.publicAddr {
			t.Fatalf("round trip of %+v = %q %q %q %v", test, raftAddr, clientAddr, publicAddr, ok)
		}
	}
	// Records written before public addresses existed have two lines.
	if _, _, publicAddr, ok := ParseMemberContext([]byte("r:1\nc:1")); !ok || publicAddr != "" {
		t.Fatal("an old two-line member record no longer parses")
	}
	for _, bad := range []string{"", "r:1", "\nc:1", "a\nb\nc\nd"} {
		if _, _, _, ok := ParseMemberContext([]byte(bad)); ok {
			t.Fatalf("ParseMemberContext(%q) accepted a malformed record", bad)
		}
	}
}

func TestMovedErrorDependsOnWhoAsks(t *testing.T) {
	err := MovedError("10.0.0.2:6380", "lb.example:16382").(movedError)
	if got := err.RESPFor(true); got != "MOVED 0 10.0.0.2:6380" {
		t.Fatalf("internal: %q", got)
	}
	if got := err.RESPFor(false); got != "MOVED 0 lb.example:16382" {
		t.Fatalf("public: %q", got)
	}
	if got := MovedError("10.0.0.2:6380", "").(movedError).RESPFor(false); got != "MOVED 0 10.0.0.2:6380" {
		t.Fatalf("no public address: %q", got)
	}
}
