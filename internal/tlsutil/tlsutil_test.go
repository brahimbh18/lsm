package tlsutil

import (
	"crypto/tls"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func node(t *testing.T, ca *CA, name string) *Configs {
	t.Helper()
	caFile, certFile, keyFile, err := WriteNode(t.TempDir(), ca, name, []string{"localhost", "127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	configs, err := Load(caFile, certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return configs
}

// handshake connects a client using dial to a server using accept and
// reports whether both sides completed the TLS handshake.
func handshake(t *testing.T, accept, dial *tls.Config) error {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", accept)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		err = conn.(*tls.Conn).Handshake()
		if err == nil {
			_, err = conn.Write([]byte("x"))
		}
		serverErr <- err
	}()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), dial)
	if err == nil {
		// TLS 1.3 clients finish before the server checks their
		// certificate: read to learn the server's verdict.
		_, err = io.ReadFull(conn, make([]byte, 1))
		conn.Close()
	}
	if sErr := <-serverErr; err == nil {
		err = sErr
	}
	return err
}

func TestNodesOfOneCATrustEachOther(t *testing.T) {
	ca, err := NewCA("test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	a, b := node(t, ca, "node-1"), node(t, ca, "node-2")
	if err := handshake(t, a.Peer, b.Dial); err != nil {
		t.Fatalf("mutual TLS between nodes of one CA failed: %v", err)
	}
}

func TestOtherCAIsRejectedBothWays(t *testing.T) {
	ca, _ := NewCA("cluster", time.Hour)
	intruderCA, _ := NewCA("intruder", time.Hour)
	member, intruder := node(t, ca, "node-1"), node(t, intruderCA, "node-9")
	if err := handshake(t, member.Peer, intruder.Dial); err == nil {
		t.Fatal("a node accepted a peer certified by another CA")
	}
	// A foreign server that asks for no certificate: only the dialing
	// node's own check can refuse it.
	if err := handshake(t, intruder.Public, member.Dial); err == nil {
		t.Fatal("a node dialed a server certified by another CA")
	}
}

func TestPeerPortRequiresACertificate(t *testing.T) {
	ca, _ := NewCA("cluster", time.Hour)
	member := node(t, ca, "node-1")
	caFile, _, _, _ := WriteNode(t.TempDir(), ca, "x", nil, time.Hour)
	plain, err := ClientConfig(caFile)
	if err != nil {
		t.Fatal(err)
	}
	plain.ServerName = "localhost"
	if err := handshake(t, member.Peer, plain); err == nil {
		t.Fatal("the peer port accepted a client without a certificate")
	}
	// The client port does not ask for one, and its certificate verifies
	// with host name checking.
	if err := handshake(t, member.Public, plain); err != nil {
		t.Fatalf("the client port rejected a CA-trusting client: %v", err)
	}
}

func TestCAKeyRoundTrip(t *testing.T) {
	ca, _ := NewCA("cluster", time.Hour)
	dir := t.TempDir()
	keyPEM, err := ca.EncodeKey()
	if err != nil {
		t.Fatal(err)
	}
	caFile, _, _, _ := WriteNode(dir, ca, "n", nil, time.Hour)
	keyFile := dir + "/ca-key.pem"
	if err := writeFile(keyFile, keyPEM); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadCA(caFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	// A node issued by the reloaded CA is trusted by one issued before.
	if err := handshake(t, node(t, ca, "a").Peer, node(t, loaded, "b").Dial); err != nil {
		t.Fatalf("certificate from reloaded CA not trusted: %v", err)
	}
}

func writeFile(path string, data []byte) error { return os.WriteFile(path, data, 0o600) }
