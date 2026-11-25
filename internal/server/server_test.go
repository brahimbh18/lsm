package server

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"testing"
	"time"

	"lsm/internal/engine"
	"lsm/internal/protocol"
)

func startTestServer(t *testing.T) (net.Listener, *engine.DB) {
	t.Helper()
	db, err := engine.Open(engine.Options{DataDir: t.TempDir(), SyncMode: engine.SyncModeSync})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	go func() { _ = New(db, Config{IdleTimeout: time.Second}).Serve(listener) }()
	t.Cleanup(func() {
		_ = listener.Close()
		_ = db.Close()
	})
	return listener, db
}

func command(name string, args ...string) []byte {
	var out []byte
	out = append(out, '*')
	out = append(out, '0'+byte(len(args)+1), '\r', '\n')
	out = protocol.Bulk(out, []byte(name))
	for _, arg := range args {
		out = protocol.Bulk(out, []byte(arg))
	}
	return out
}

func TestRESPCommandsAndPipeline(t *testing.T) {
	listener, _ := startTestServer(t)
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var input []byte
	input = append(input, command("SET", "foo", "bar")...)
	input = append(input, command("GET", "foo")...)
	input = append(input, command("GET", "missing")...)
	input = append(input, command("DEL", "foo")...)
	input = append(input, command("DEL", "foo")...)
	input = append(input, command("GET", "foo")...)
	input = append(input, command("PING")...)
	if _, err := conn.Write(input); err != nil {
		t.Fatal(err)
	}

	reader := bufio.NewReader(conn)
	for _, want := range []string{"+OK\r\n", "$3\r\n", "bar\r\n", "$-1\r\n", ":1\r\n", ":0\r\n", "$-1\r\n", "+PONG\r\n"} {
		got, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("reply = %q, want %q", got, want)
		}
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	listener, _ := startTestServer(t)
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("*1\r\n:1\r\n"))
	reader := bufio.NewReader(conn)
	got, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix([]byte(got), []byte("-ERR Protocol error:")) {
		t.Fatalf("unexpected protocol error: %q", got)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := reader.ReadByte(); err == nil {
		t.Fatal("connection remained open")
	}
}

// failingReadStore is a Store whose reads fail, as when a table is corrupt.
type failingReadStore struct {
	deletes int
}

func (s *failingReadStore) Put(key, value []byte) error { return nil }
func (s *failingReadStore) Delete(key []byte) error {
	s.deletes++
	return nil
}
func (s *failingReadStore) Get(key []byte) ([]byte, bool, error) {
	return nil, false, errors.New("SSTable checksum mismatch")
}

func TestReadErrorsReturnRESPErrorNotNil(t *testing.T) {
	store := &failingReadStore{}
	server := New(store, Config{})
	want := []byte("-ERR internal storage error\r\n")
	for _, cmd := range []protocol.Command{
		{Name: []byte("GET"), Args: [][]byte{[]byte("k")}},
		{Name: []byte("DEL"), Args: [][]byte{[]byte("k")}},
	} {
		if got, _ := server.dispatch(cmd, nil); !bytes.Equal(got, want) {
			t.Errorf("%s reply = %q, want %q", cmd.Name, got, want)
		}
	}
	if store.deletes != 0 {
		t.Fatalf("DEL deleted %d keys after a failed read", store.deletes)
	}
}

func TestOnlyBasicCommandsAreSupported(t *testing.T) {
	server := New(&failingReadStore{}, Config{})
	for _, name := range []string{"MSET", "MGET", "EXISTS", "RANGE", "QUIT", "CONFIG", "COMMAND"} {
		got, _ := server.dispatch(protocol.Command{Name: []byte(name), Args: [][]byte{[]byte("k")}}, nil)
		if want := "-ERR unknown command '" + name + "'\r\n"; string(got) != want {
			t.Errorf("%s reply = %q, want %q", name, got, want)
		}
	}
	for _, cmd := range []protocol.Command{
		{Name: []byte("DEL"), Args: [][]byte{[]byte("a"), []byte("b")}},
		{Name: []byte("SET"), Args: [][]byte{[]byte("k")}},
		{Name: []byte("GET")},
		{Name: []byte("PING"), Args: [][]byte{[]byte("x")}},
	} {
		got, _ := server.dispatch(cmd, nil)
		if want := "-ERR wrong number of arguments for '" + string(cmd.Name) + "' command\r\n"; string(got) != want {
			t.Errorf("%s reply = %q, want %q", cmd.Name, got, want)
		}
	}
}
