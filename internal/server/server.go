package server

import (
	"errors"
	"fmt"
	"net"
	"time"

	"lsm/internal/engine"
	"lsm/internal/protocol"
)

type Store interface {
	Put(key, value []byte) error
	Get(key []byte) ([]byte, bool, error)
	Delete(key []byte) error
}

type Config struct {
	Limits         protocol.Limits
	IdleTimeout    time.Duration
	MaxConnections int
	ReadBufferSize int
}

var DefaultConfig = Config{
	Limits: protocol.DefaultLimits, IdleTimeout: 30 * time.Second,
	MaxConnections: 1000, ReadBufferSize: 4096,
}

type Server struct {
	cfg   Config
	store Store
	sem   chan struct{}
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
	return &Server{cfg: cfg, store: store, sem: make(chan struct{}, cfg.MaxConnections)}
}

func (s *Server) Serve(ln net.Listener) error {
	defer ln.Close()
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
			go func() {
				defer func() { <-s.sem }()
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
	for {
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
				var closeAfter bool
				out, closeAfter = s.dispatch(result.Command, out)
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

// dispatch runs one command. The server supports only the key-value basics,
// under their Redis names so redis-cli and redis-benchmark work:
//
//	SET key value  put a value; replies +OK
//	GET key        get a value; replies the value or nil
//	DEL key        delete a key; replies 1 if it existed, else 0
//	PING           health check; replies +PONG
func (s *Server) dispatch(cmd protocol.Command, out []byte) ([]byte, bool) {
	name := string(cmd.Name)
	switch name {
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
			return storeError(out, err), false
		}
		return protocol.SimpleString(out, []byte("OK")), false
	case "GET":
		if len(cmd.Args) != 1 {
			return wrongArgs(out, name), false
		}
		value, ok, err := s.store.Get(cmd.Args[0])
		if err != nil {
			return storeError(out, err), false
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
			return storeError(out, err), false
		}
		if !ok {
			return protocol.Integer(out, 0), false
		}
		if err := s.store.Delete(cmd.Args[0]); err != nil {
			return storeError(out, err), false
		}
		return protocol.Integer(out, 1), false
	default:
		return protocol.Error(out, []byte(fmt.Sprintf("ERR unknown command '%s'", name))), false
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

func storeError(out []byte, err error) []byte {
	var respErr RESPError
	if errors.As(err, &respErr) {
		return protocol.Error(out, []byte(respErr.RESP()))
	}
	if errors.Is(err, engine.ErrClosed) {
		return protocol.Error(out, []byte("ERR database is closed"))
	}
	return protocol.Error(out, []byte("ERR internal storage error"))
}
