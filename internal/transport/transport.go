// Package transport carries Raft messages between nodes over TCP.
//
// Each node listens on one address. For every peer it keeps one outgoing
// connection, fed by a bounded queue: Send never blocks (a full queue drops
// the message, which Raft tolerates and repairs by resending). A broken
// connection is redialed with backoff. Incoming connections are read by one
// goroutine each, which decodes frames and calls the Handler.
//
// Frame format: length (u32) | CRC-32C of payload (u32) | payload, where the
// payload is one encoded message (see encodeMessage), tagged with the Raft
// group it belongs to, so one transport can serve many groups (sharding).
package transport

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"lsm/internal/raft"
)

const (
	frameHeaderSize  = 8
	defaultQueueSize = 1024
	// DefaultMaxFrameSize bounds one frame (and one message). A snapshot is
	// sent as one message, so this also bounds the state machine's size.
	DefaultMaxFrameSize = 1 << 30
	dialTimeout         = 2 * time.Second
	writeTimeout        = 5 * time.Second
	maxBackoff          = time.Second
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Handler receives each message that arrives, with its group.
type Handler func(group uint64, m raft.Message)

// Config configures a transport.
type Config struct {
	// ListenAddr is the address to accept peer connections on, e.g. ":7001".
	ListenAddr string
	// Peers maps each other node to its listen address.
	Peers map[raft.NodeID]string
	// Handler is called, from the connection's goroutine, for every message.
	Handler Handler
	// ServerTLS and ClientTLS, if set, encrypt and authenticate connections
	// (step 17). Both nil means plain TCP.
	ServerTLS *tls.Config
	ClientTLS *tls.Config
	// QueueSize is the per-peer outgoing queue length (default 1024).
	QueueSize int
	// MaxFrameSize bounds one frame (default DefaultMaxFrameSize).
	MaxFrameSize int
	// Logf logs connection problems; nil uses log.Printf.
	Logf func(format string, args ...any)
}

// Transport is a running node-to-node transport.
type Transport struct {
	config   Config
	listener net.Listener

	mu      sync.Mutex
	peers   map[raft.NodeID]*peer
	inbound map[net.Conn]struct{}
	closed  bool
	wg      sync.WaitGroup
}

// Start listens on config.ListenAddr and starts senders for every peer.
func Start(config Config) (*Transport, error) {
	if config.Handler == nil {
		return nil, errors.New("transport: Handler is required")
	}
	if config.QueueSize <= 0 {
		config.QueueSize = defaultQueueSize
	}
	if config.MaxFrameSize <= 0 {
		config.MaxFrameSize = DefaultMaxFrameSize
	}
	if config.Logf == nil {
		config.Logf = log.Printf
	}
	listener, err := net.Listen("tcp", config.ListenAddr)
	if err != nil {
		return nil, err
	}
	if config.ServerTLS != nil {
		listener = tls.NewListener(listener, config.ServerTLS)
	}
	t := &Transport{config: config, listener: listener,
		peers: make(map[raft.NodeID]*peer), inbound: make(map[net.Conn]struct{})}
	for id, addr := range config.Peers {
		t.SetPeer(id, addr)
	}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

// Addr is the address the transport listens on.
func (t *Transport) Addr() net.Addr {
	return t.listener.Addr()
}

// SetPeer adds a peer or changes its address (membership changes).
func (t *Transport) SetPeer(id raft.NodeID, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	if existing, ok := t.peers[id]; ok {
		if existing.addr == addr {
			return
		}
		existing.stop()
	}
	p := &peer{transport: t, id: id, addr: addr,
		queue: make(chan []byte, t.config.QueueSize), done: make(chan struct{})}
	t.peers[id] = p
	t.wg.Add(1)
	go p.run()
}

// RemovePeer stops sending to a peer.
func (t *Transport) RemovePeer(id raft.NodeID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.peers[id]; ok {
		p.stop()
		delete(t.peers, id)
	}
}

// Send queues messages of one group for their recipients. It never blocks:
// messages for unknown peers or full queues are dropped.
func (t *Transport) Send(group uint64, messages []raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range messages {
		p, ok := t.peers[m.To]
		if !ok {
			continue
		}
		frame := makeFrame(encodeMessage(nil, group, m))
		select {
		case p.queue <- frame:
		default: // queue full: drop; Raft will resend
		}
	}
}

// Group returns a raftnode.Transport that sends messages of one group.
func (t *Transport) Group(group uint64) GroupTransport {
	return GroupTransport{transport: t, group: group}
}

// GroupTransport sends the messages of one Raft group.
type GroupTransport struct {
	transport *Transport
	group     uint64
}

// Send implements raftnode.Transport.
func (g GroupTransport) Send(messages []raft.Message) {
	g.transport.Send(g.group, messages)
}

// Close stops listening, closes every connection, and waits for the
// transport's goroutines to exit.
func (t *Transport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	err := t.listener.Close()
	for _, p := range t.peers {
		p.stop()
	}
	for conn := range t.inbound {
		_ = conn.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return err
}

func (t *Transport) accept() {
	defer t.wg.Done()
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			return // closed
		}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = conn.Close()
			return
		}
		t.inbound[conn] = struct{}{}
		t.wg.Add(1)
		t.mu.Unlock()
		go t.read(conn)
	}
}

// read decodes frames from one incoming connection until it fails.
func (t *Transport) read(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		_ = conn.Close()
		t.mu.Lock()
		delete(t.inbound, conn)
		t.mu.Unlock()
	}()
	reader := bufio.NewReaderSize(conn, 64<<10)
	header := make([]byte, frameHeaderSize)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[0:4])
		if int64(length) > int64(t.config.MaxFrameSize) {
			t.config.Logf("transport: frame of %d bytes from %s exceeds the limit", length, conn.RemoteAddr())
			return
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return
		}
		if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(header[4:8]) {
			t.config.Logf("transport: checksum mismatch from %s", conn.RemoteAddr())
			return
		}
		group, m, err := decodeMessage(payload)
		if err != nil {
			t.config.Logf("transport: bad message from %s: %v", conn.RemoteAddr(), err)
			return
		}
		t.config.Handler(group, m)
	}
}

func makeFrame(payload []byte) []byte {
	frame := make([]byte, frameHeaderSize, frameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.Checksum(payload, crcTable))
	return append(frame, payload...)
}

// peer sends queued frames to one node over one connection, redialing with
// backoff when it breaks.
type peer struct {
	transport *Transport
	id        raft.NodeID
	addr      string
	queue     chan []byte
	done      chan struct{}
	stopOnce  sync.Once
}

func (p *peer) stop() {
	p.stopOnce.Do(func() { close(p.done) })
}

func (p *peer) run() {
	defer p.transport.wg.Done()
	backoff := 10 * time.Millisecond
	for {
		conn, err := p.dial()
		if err != nil {
			select {
			case <-p.done:
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = 10 * time.Millisecond
		if done := p.send(conn); done {
			return
		}
	}
}

func (p *peer) dial() (net.Conn, error) {
	dialer := &net.Dialer{Timeout: dialTimeout}
	if config := p.transport.config.ClientTLS; config != nil {
		return tls.DialWithDialer(dialer, "tcp", p.addr, config)
	}
	return dialer.Dial("tcp", p.addr)
}

// send writes queued frames to conn, batching whatever is waiting into one
// flush. It returns true when the peer was stopped, false when the
// connection broke and should be redialed.
func (p *peer) send(conn net.Conn) bool {
	defer conn.Close()
	writer := bufio.NewWriterSize(conn, 64<<10)
	for {
		var frame []byte
		select {
		case <-p.done:
			return true
		case frame = <-p.queue:
		}
		_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		for {
			if _, err := writer.Write(frame); err != nil {
				return false
			}
			select {
			case frame = <-p.queue:
				continue
			default:
			}
			break
		}
		if err := writer.Flush(); err != nil {
			p.transport.config.Logf("transport: send to node %d (%s): %v", p.id, p.addr, err)
			return false
		}
	}
}

// String describes the transport for logs.
func (t *Transport) String() string {
	return fmt.Sprintf("transport(%s)", t.listener.Addr())
}
