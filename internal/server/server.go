package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lsm/internal/engine"
	"lsm/internal/protocol"
)

type Store interface {
	Put(key, value []byte) error
	Get(key []byte) ([]byte, bool, error)
	Delete(key []byte) error
}

// ClusterAdmin is implemented by stores that manage cluster membership:
//
//	CLUSTER ADD <id> <raft addr> <client addr> [<public addr>]
//	                                             add a node (as a learner, promoted when caught up);
//	                                             the public address, if given, is what clients outside
//	                                             the nodes' network are redirected to
//	CLUSTER REMOVE <id>                          remove a node
//	CLUSTER MEMBERS                              "id role address" per member
type ClusterAdmin interface {
	AddNode(id uint64, raftAddr, clientAddr, publicAddr string) error
	RemoveNode(id uint64) error
	Members() string
}

// ShardAdmin is implemented by sharded stores: SHARD <subcommand> <args>
// runs a per-shard admin command and returns its text as a bulk string.
type ShardAdmin interface {
	ShardCommand(args [][]byte) (string, error)
}

// ShardLister is implemented by sharded stores; SHARDS returns the shard
// map, one shard per line.
type ShardLister interface {
	Shards() string
}

// StatusReporter is implemented by stores that can describe themselves; the
// STATUS command returns the text as a bulk string ("field:value" lines).
type StatusReporter interface {
	Status() string
}

type Config struct {
	Limits         protocol.Limits
	IdleTimeout    time.Duration
	MaxConnections int
	ReadBufferSize int
	// Password, if set, must be given with AUTH on each connection before
	// any other command except PING (like Redis's requirepass).
	Password string
}

var DefaultConfig = Config{
	Limits: protocol.DefaultLimits, IdleTimeout: 30 * time.Second,
	MaxConnections: 1000, ReadBufferSize: 4096,
}

type Server struct {
	cfg   Config
	store Store
	sem   chan struct{}

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	active   sync.WaitGroup
	stopping atomic.Bool
}

func New(store Store, cfg Config) *Server {
	if cfg.Limits.MaxArrayLength <= 0 {
		cfg.Limits = protocol.DefaultLimits
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = DefaultConfig.IdleTimeout
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = DefaultConfig.MaxConnections
	}
	if cfg.ReadBufferSize <= 0 {
		cfg.ReadBufferSize = DefaultConfig.ReadBufferSize
	}
	return &Server{cfg: cfg, store: store, sem: make(chan struct{}, cfg.MaxConnections),
		conns: make(map[net.Conn]struct{})}
}

// Shutdown stops accepting connections and waits for open ones to finish:
// each connection completes the command it is running, sends the reply, and
// closes; idle connections close at once. Connections still running when
// ctx ends are closed. Serve returns net.ErrClosed.
func (s *Server) Shutdown(ctx context.Context) error {
	s.stopping.Store(true)
	s.mu.Lock()
	if s.listener != nil {
		_ = s.listener.Close()
	}
	for conn := range s.conns {
		// Wake connections blocked waiting for a request.
		_ = conn.SetReadDeadline(time.Now())
	}
	s.mu.Unlock()
	finished := make(chan struct{})
	go func() {
		s.active.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		<-finished
		return ctx.Err()
	}
}

func (s *Server) Serve(ln net.Listener) error {
	defer ln.Close()
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	if s.stopping.Load() {
		return net.ErrClosed
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetNoDelay(true)
		}
		select {
		case s.sem <- struct{}{}:
			s.mu.Lock()
			if s.stopping.Load() {
				// Accepted as Shutdown began: Shutdown may already be
				// waiting for active connections, so this one must not start.
				s.mu.Unlock()
				<-s.sem
				_ = conn.Close()
				continue
			}
			s.conns[conn] = struct{}{}
			s.active.Add(1)
			s.mu.Unlock()
			go func() {
				defer func() {
					s.mu.Lock()
					delete(s.conns, conn)
					s.mu.Unlock()
					s.active.Done()
					<-s.sem
				}()
				s.serveConn(conn)
			}()
		default:
			_, _ = conn.Write(protocol.Error(nil, []byte("ERR max connections reached")))
			_ = conn.Close()
		}
	}
}

func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 0, s.cfg.ReadBufferSize)
	readBuf := make([]byte, s.cfg.ReadBufferSize)
	out := make([]byte, 0, s.cfg.ReadBufferSize)
	authenticated := s.cfg.Password == ""
	internal := false // set by INTERNAL
	for {
		if s.stopping.Load() {
			return // shutting down: the previous command was answered
		}
		_ = conn.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		n, err := conn.Read(readBuf)
		if n > 0 {
			buf = append(buf, readBuf[:n]...)
			for len(buf) > 0 {
				result := protocol.ParseRequest(buf, s.cfg.Limits)
				if result.Status == protocol.Incomplete {
					break
				}
				if result.Status == protocol.ProtocolError {
					out = protocol.Error(out, []byte("ERR Protocol error: "+result.Err.Error()))
					_, _ = conn.Write(out)
					return
				}
				var closeAfter, answered bool
				if !authenticated || isAuth(result.Command) {
					out, authenticated, answered = s.auth(result.Command, out, authenticated)
				}
				if !answered && strings.EqualFold(string(result.Command.Name), "INTERNAL") {
					// Another node: redirects on this connection carry internal
					// addresses (see Config.AdvertisedClientAddrs in cluster).
					internal, answered = true, true
					out = protocol.SimpleString(out, []byte("OK"))
				}
				if !answered {
					out, closeAfter = s.dispatchConn(result.Command, out, internal)
				}
				buf = buf[result.Consumed:]
				if closeAfter {
					_, _ = conn.Write(out)
					return
				}
			}
			if len(out) > 0 {
				if _, err := conn.Write(out); err != nil {
					return
				}
				out = out[:0]
			}
		}
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			return
		}
	}
}

func isAuth(cmd protocol.Command) bool {
	return strings.EqualFold(string(cmd.Name), "AUTH")
}

// auth handles AUTH, and refuses commands sent before a successful AUTH
// (except PING, which reveals nothing). It reports the new
// authentication state and whether it answered the command.
func (s *Server) auth(cmd protocol.Command, out []byte, authenticated bool) ([]byte, bool, bool) {
	if !isAuth(cmd) {
		if strings.EqualFold(string(cmd.Name), "PING") {
			return out, authenticated, false
		}
		return protocol.Error(out, []byte("NOAUTH Authentication required.")), authenticated, true
	}
	if s.cfg.Password == "" {
		return protocol.Error(out, []byte("ERR AUTH <password> called without any password configured")), authenticated, true
	}
	// AUTH <password>, or AUTH default <password> (Redis 6 form).
	var given []byte
	switch {
	case len(cmd.Args) == 1:
		given = cmd.Args[0]
	case len(cmd.Args) == 2 && string(cmd.Args[0]) == "default":
		given = cmd.Args[1]
	default:
		return wrongArgs(out, "AUTH"), authenticated, true
	}
	if subtle.ConstantTimeCompare(given, []byte(s.cfg.Password)) != 1 {
		return protocol.Error(out, []byte("WRONGPASS invalid username-password pair or user is disabled.")), false, true
	}
	return protocol.SimpleString(out, []byte("OK")), true, true
}

// dispatch runs one command. The server supports only the key-value basics,
// under their Redis names so redis-cli and redis-benchmark work:
//
//	SET key value  put a value; replies +OK
//	GET key        get a value; replies the value or nil
//	DEL key        delete a key; replies 1 if it existed, else 0
//	PING           health check; replies +PONG
func (s *Server) dispatch(cmd protocol.Command, out []byte) ([]byte, bool) {
	return s.dispatchConn(cmd, out, false)
}

// dispatchConn is dispatch for a connection that may be internal (another
// node, see INTERNAL): redirects to internal connections carry the nodes'
// internal addresses.
func (s *Server) dispatchConn(cmd protocol.Command, out []byte, internal bool) ([]byte, bool) {
	name := string(cmd.Name)
	switch name {
	case "CLUSTER":
		return s.cluster(cmd, out, internal), false
	case "SHARD":
		admin, ok := s.store.(ShardAdmin)
		if !ok {
			return protocol.Error(out, []byte("ERR SHARD is not available on this server")), false
		}
		reply, err := admin.ShardCommand(cmd.Args)
		if err != nil {
			return storeError(out, err, internal), false
		}
		return protocol.Bulk(out, []byte(reply)), false
	case "SHARDS":
		lister, ok := s.store.(ShardLister)
		if !ok {
			return protocol.Error(out, []byte("ERR SHARDS is not available on this server")), false
		}
		return protocol.Bulk(out, []byte(lister.Shards())), false
	case "STATUS":
		reporter, ok := s.store.(StatusReporter)
		if !ok {
			return protocol.Error(out, []byte("ERR STATUS is not available on this server")), false
		}
		return protocol.Bulk(out, []byte(reporter.Status())), false
	case "PING":
		if len(cmd.Args) != 0 {
			return wrongArgs(out, name), false
		}
		return protocol.SimpleString(out, []byte("PONG")), false
	case "SET":
		if len(cmd.Args) != 2 {
			return wrongArgs(out, name), false
		}
		if err := s.store.Put(cmd.Args[0], cmd.Args[1]); err != nil {
			return storeError(out, err, internal), false
		}
		return protocol.SimpleString(out, []byte("OK")), false
	case "GET":
		if len(cmd.Args) != 1 {
			return wrongArgs(out, name), false
		}
		value, ok, err := s.store.Get(cmd.Args[0])
		if err != nil {
			return storeError(out, err, internal), false
		}
		if !ok {
			return protocol.NullBulk(out), false
		}
		return protocol.Bulk(out, value), false
	case "DEL":
		if len(cmd.Args) != 1 {
			return wrongArgs(out, name), false
		}
		_, ok, err := s.store.Get(cmd.Args[0])
		if err != nil {
			return storeError(out, err, internal), false
		}
		if !ok {
			return protocol.Integer(out, 0), false
		}
		if err := s.store.Delete(cmd.Args[0]); err != nil {
			return storeError(out, err, internal), false
		}
		return protocol.Integer(out, 1), false
	default:
		return protocol.Error(out, []byte(fmt.Sprintf("ERR unknown command '%s'", name))), false
	}
}

// cluster runs a CLUSTER subcommand.
func (s *Server) cluster(cmd protocol.Command, out []byte, internal bool) []byte {
	admin, ok := s.store.(ClusterAdmin)
	if !ok {
		return protocol.Error(out, []byte("ERR CLUSTER is not available on this server"))
	}
	if len(cmd.Args) == 0 {
		return wrongArgs(out, "CLUSTER")
	}
	parseID := func(arg []byte) (uint64, bool) {
		id, err := strconv.ParseUint(string(arg), 10, 64)
		return id, err == nil && id > 0
	}
	switch sub := strings.ToUpper(string(cmd.Args[0])); {
	case sub == "MEMBERS" && len(cmd.Args) == 1:
		return protocol.Bulk(out, []byte(admin.Members()))
	case sub == "ADD" && (len(cmd.Args) == 4 || len(cmd.Args) == 5):
		id, ok := parseID(cmd.Args[1])
		if !ok {
			return protocol.Error(out, []byte("ERR node ID must be a positive number"))
		}
		public := ""
		if len(cmd.Args) == 5 {
			public = string(cmd.Args[4])
		}
		if err := admin.AddNode(id, string(cmd.Args[2]), string(cmd.Args[3]), public); err != nil {
			return storeError(out, err, internal)
		}
		return protocol.SimpleString(out, []byte("OK"))
	case sub == "REMOVE" && len(cmd.Args) == 2:
		id, ok := parseID(cmd.Args[1])
		if !ok {
			return protocol.Error(out, []byte("ERR node ID must be a positive number"))
		}
		if err := admin.RemoveNode(id); err != nil {
			return storeError(out, err, internal)
		}
		return protocol.SimpleString(out, []byte("OK"))
	default:
		return protocol.Error(out, []byte("ERR usage: CLUSTER ADD <id> <raft addr> <client addr> [<public addr>] | CLUSTER REMOVE <id> | CLUSTER MEMBERS"))
	}
}

func wrongArgs(out []byte, name string) []byte {
	return protocol.Error(out, []byte(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name)))
}

// RESPError is implemented by store errors that choose their own RESP error
// line, such as "MOVED 0 host:port" (redis-cli -c follows it) or "TRYAGAIN".
type RESPError interface {
	error
	RESP() string
}

// RedirectError is a RESPError whose text depends on who asks: internal
// connections (other nodes) get internal addresses, clients get public ones.
type RedirectError interface {
	RESPError
	RESPFor(internal bool) string
}

func storeError(out []byte, err error, internal bool) []byte {
	var redirect RedirectError
	if errors.As(err, &redirect) {
		return protocol.Error(out, []byte(redirect.RESPFor(internal)))
	}
	var respErr RESPError
	if errors.As(err, &respErr) {
		return protocol.Error(out, []byte(respErr.RESP()))
	}
	if errors.Is(err, engine.ErrClosed) {
		return protocol.Error(out, []byte("ERR database is closed"))
	}
	return protocol.Error(out, []byte("ERR internal storage error"))
}
