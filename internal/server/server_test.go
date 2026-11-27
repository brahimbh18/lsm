package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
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

// slowStore blocks in Put until released, to hold a command in flight.
type slowStore struct {
	started, release chan struct{}
}

func (s *slowStore) Put(key, value []byte) error {
	close(s.started)
	<-s.release
	return nil
}
func (s *slowStore) Get(key []byte) ([]byte, bool, error) { return nil, false, nil }
func (s *slowStore) Delete(key []byte) error              { return nil }
func (s *slowStore) Status() string                       { return "role:test\r\n" }

func TestShutdownFinishesInFlightCommandsAndClosesIdleOnes(t *testing.T) {
	store := &slowStore{started: make(chan struct{}), release: make(chan struct{})}
	srv := New(store, Config{IdleTimeout: time.Minute})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()

	busy, _ := net.Dial("tcp", listener.Addr().String())
	defer busy.Close()
	idle, _ := net.Dial("tcp", listener.Addr().String())
	defer idle.Close()
	busy.Write(command("SET", "k", "v"))
	<-store.started

	shutdown := make(chan error, 1)
	go func() { shutdown <- srv.Shutdown(context.Background()) }()
	// The idle connection is closed right away.
	idle.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := idle.Read(make([]byte, 1)); err == nil {
		t.Fatal("idle connection still open during shutdown")
	}
	select {
	case <-shutdown:
		t.Fatal("Shutdown returned while a command was still running")
	case <-time.After(50 * time.Millisecond):
	}
	// The in-flight command finishes and its client gets the reply.
	close(store.release)
	busy.SetReadDeadline(time.Now().Add(2 * time.Second))
	reply, err := bufio.NewReader(busy).ReadString('\n')
	if err != nil || reply != "+OK\r\n" {
		t.Fatalf("in-flight command reply = %q, %v; want +OK", reply, err)
	}
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-served; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve returned %v, want net.ErrClosed", err)
	}
}

func TestShutdownDeadlineClosesStuckConnections(t *testing.T) {
	store := &slowStore{started: make(chan struct{}), release: make(chan struct{})}
	defer close(store.release)
	srv := New(store, Config{IdleTimeout: time.Minute})
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(listener)
	conn, _ := net.Dial("tcp", listener.Addr().String())
	defer conn.Close()
	conn.Write(command("SET", "k", "v"))
	<-store.started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	go func() {
		time.Sleep(200 * time.Millisecond)
		store.release <- struct{}{} // unblock Put after the deadline passed
	}()
	if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown with a stuck command: err = %v, want DeadlineExceeded", err)
	}
}

func TestStatusCommand(t *testing.T) {
	srv := New(&slowStore{}, Config{})
	out, _ := srv.dispatch(protocol.Command{Name: []byte("STATUS")}, nil)
	if !bytes.Equal(out, protocol.Bulk(nil, []byte("role:test\r\n"))) {
		t.Fatalf("STATUS = %q", out)
	}
	plain := New(&failingReadStore{}, Config{})
	out, _ = plain.dispatch(protocol.Command{Name: []byte("STATUS")}, nil)
	if !bytes.HasPrefix(out, []byte("-ERR")) {
		t.Fatalf("STATUS on a store without status = %q, want an error", out)
	}
}

func TestRequirePassGatesEveryConnection(t *testing.T) {
	db, err := engine.Open(engine.Options{DataDir: t.TempDir(), SyncMode: engine.SyncModeSync})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() { _ = New(db, Config{IdleTimeout: time.Second, Password: "s3cret"}).Serve(listener) }()

	// talk sends commands on a fresh connection and returns the replies.
	talk := func(commands ...[]byte) string {
		conn, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		var replies bytes.Buffer
		for _, c := range commands {
			if _, err := conn.Write(c); err != nil {
				t.Fatal(err)
			}
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			replies.WriteString(line)
			if line[0] == '$' && line != "$-1\r\n" {
				value, _ := reader.ReadString('\n')
				replies.WriteString(value)
			}
		}
		return replies.String()
	}
	if got, want := talk(command("PING"), command("SET", "k", "v"), command("GET", "k")),
		"+PONG\r\n-NOAUTH Authentication required.\r\n-NOAUTH Authentication required.\r\n"; got != want {
		t.Fatalf("before AUTH: %q, want %q", got, want)
	}
	if got, want := talk(command("AUTH", "wrong"), command("SET", "k", "v")),
		"-WRONGPASS invalid username-password pair or user is disabled.\r\n-NOAUTH Authentication required.\r\n"; got != want {
		t.Fatalf("wrong password: %q, want %q", got, want)
	}
	if got, want := talk(command("AUTH", "s3cret"), command("SET", "k", "v"), command("GET", "k")),
		"+OK\r\n+OK\r\n$1\r\nv\r\n"; got != want {
		t.Fatalf("after AUTH: %q, want %q", got, want)
	}
	if got, want := talk(command("AUTH", "default", "s3cret"), command("GET", "k")), "+OK\r\n$1\r\nv\r\n"; got != want {
		t.Fatalf("AUTH default <password>: %q, want %q", got, want)
	}
	// Authentication belongs to the connection, not the client address.
	if got, want := talk(command("GET", "k")), "-NOAUTH Authentication required.\r\n"; got != want {
		t.Fatalf("new connection: %q, want %q", got, want)
	}
	// A wrong AUTH after a right one logs the connection out.
	if got, want := talk(command("AUTH", "s3cret"), command("AUTH", "nope"), command("GET", "k")),
		"+OK\r\n-WRONGPASS invalid username-password pair or user is disabled.\r\n-NOAUTH Authentication required.\r\n"; got != want {
		t.Fatalf("re-AUTH with a wrong password: %q, want %q", got, want)
	}
}

func TestAuthWithoutPasswordConfigured(t *testing.T) {
	server := New(&failingReadStore{}, Config{})
	got, _, _ := server.auth(protocol.Command{Name: []byte("AUTH"), Args: [][]byte{[]byte("x")}}, nil, true)
	if want := "-ERR AUTH <password> called without any password configured\r\n"; string(got) != want {
		t.Fatalf("AUTH = %q, want %q", got, want)
	}
}

// recordingAdmin is a store that records CLUSTER ADD arguments.
type recordingAdmin struct {
	failingReadStore
	added []string
}

func (a *recordingAdmin) AddNode(id uint64, raftAddr, clientAddr, publicAddr string) error {
	a.added = append(a.added, fmt.Sprint(id, " ", raftAddr, " ", clientAddr, " [", publicAddr, "]"))
	return nil
}
func (a *recordingAdmin) RemoveNode(uint64) error { return nil }
func (a *recordingAdmin) Members() string         { return "" }

func TestClusterAddTakesAnOptionalPublicAddress(t *testing.T) {
	admin := &recordingAdmin{}
	srv := New(admin, Config{})
	for _, args := range [][]string{{"ADD", "4", "r:7004", "c:6384"}, {"ADD", "5", "r:7005", "c:6385", "lb:16385"}} {
		cmd := protocol.Command{Name: []byte("CLUSTER")}
		for _, arg := range args {
			cmd.Args = append(cmd.Args, []byte(arg))
		}
		if got, _ := srv.dispatch(cmd, nil); string(got) != "+OK\r\n" {
			t.Fatalf("CLUSTER %v = %q", args, got)
		}
	}
	want := []string{"4 r:7004 c:6384 []", "5 r:7005 c:6385 [lb:16385]"}
	if fmt.Sprint(admin.added) != fmt.Sprint(want) {
		t.Fatalf("added %q, want %q", admin.added, want)
	}
}
