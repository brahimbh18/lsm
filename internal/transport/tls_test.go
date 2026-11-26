package transport

import (
	"testing"
	"time"

	"lsm/internal/raft"
	"lsm/internal/tlsutil"
)

func tlsConfigs(t *testing.T, ca *tlsutil.CA, name string) *tlsutil.Configs {
	t.Helper()
	caFile, certFile, keyFile, err := tlsutil.WriteNode(t.TempDir(), ca, name, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	configs, err := tlsutil.Load(caFile, certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return configs
}

// TestOnlyNodesOfTheClusterCAAreHeard sends from a member and from a node
// certified by another CA to the same receiver: only the member's messages
// arrive.
func TestOnlyNodesOfTheClusterCAAreHeard(t *testing.T) {
	ca, _ := tlsutil.NewCA("cluster", time.Hour)
	otherCA, _ := tlsutil.NewCA("other", time.Hour)
	receiverTLS := tlsConfigs(t, ca, "receiver")
	received := &inbox{}
	receiver, err := Start(Config{ListenAddr: "127.0.0.1:0", Handler: received.handle,
		ServerTLS: receiverTLS.Peer, ClientTLS: receiverTLS.Dial, Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	start := func(configs *tlsutil.Configs) *Transport {
		sender, err := Start(Config{ListenAddr: "127.0.0.1:0",
			Peers:     map[raft.NodeID]string{2: receiver.Addr().String()},
			ServerTLS: configs.Peer, ClientTLS: configs.Dial,
			Handler: func(uint64, raft.Message) {}, Logf: func(string, ...any) {}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sender.Close() })
		return sender
	}
	// The intruder accepts any server certificate, as an attacker would:
	// only the receiver's own check can keep it out.
	intruderTLS := tlsConfigs(t, otherCA, "intruder")
	intruderTLS.Dial.VerifyConnection = nil
	intruder, member := start(intruderTLS), start(tlsConfigs(t, ca, "member"))
	for index := range 20 {
		intruder.Send(0, []raft.Message{{Type: raft.MsgAppendEntries, From: 9, To: 2, Term: 1000 + uint64(index)}})
	}
	for index := range 20 {
		member.Send(0, []raft.Message{{Type: raft.MsgAppendEntries, From: 1, To: 2, Term: uint64(index)}})
	}
	waitFor(t, "the member's messages", func() bool { return received.count() >= 20 })
	time.Sleep(100 * time.Millisecond) // give the intruder's messages time to (not) arrive
	received.mu.Lock()
	defer received.mu.Unlock()
	for _, m := range received.messages {
		if m.From != 1 {
			t.Fatalf("a message from a node of another CA was delivered: %+v", m)
		}
	}
}
