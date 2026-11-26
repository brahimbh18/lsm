package client_test

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lsm/internal/client"
	"lsm/internal/server"
)

// mapStore is a minimal server.Store.
type mapStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

func (s *mapStore) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[string(key)] = value
	return nil
}

func (s *mapStore) Get(key []byte) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.data[string(key)]
	return value, ok, nil
}

func (s *mapStore) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, string(key))
	return nil
}

// countingListener counts accepted connections.
type countingListener struct {
	net.Listener
	accepted atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

func TestConnectionsAreReusedAndReplacedWhenClosed(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: raw}
	// A short idle timeout: the server closes connections the client keeps.
	srv := server.New(&mapStore{data: map[string][]byte{}},
		server.Config{IdleTimeout: 50 * time.Millisecond, Password: "pw"})
	go srv.Serve(listener)
	defer listener.Close()

	c := client.New(listener.Addr().String())
	c.Password = "pw"
	defer c.Close()
	for range 100 {
		if err := c.Set("k", "v"); err != nil {
			t.Fatal(err)
		}
	}
	if n := listener.accepted.Load(); n != 1 {
		t.Fatalf("100 sequential commands opened %d connections, want 1", n)
	}
	time.Sleep(150 * time.Millisecond) // the server closes the idle connection
	if value, ok, err := c.Get("k"); err != nil || !ok || value != "v" {
		t.Fatalf("Get after the server closed the idle connection = %q, %v, %v", value, ok, err)
	}
	if n := listener.accepted.Load(); n != 2 {
		t.Fatalf("after the idle close: %d connections, want 2", n)
	}
}
