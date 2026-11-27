// Package client is a small cluster-aware RESP client: it follows MOVED
// redirects to the leader and retries TRYAGAIN replies and unreachable
// nodes until its timeout.
package client

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Reply is one RESP reply.
type Reply struct {
	// Kind is '+' (simple string), '-' (error), ':' (integer), or '$' (bulk).
	Kind byte
	Text string
	Int  int64
	Nil  bool // a null bulk string (missing key)
}

// ErrUnavailable is returned when no node answered within the timeout.
var ErrUnavailable = errors.New("client: cluster unavailable")

// Error is a RESP error reply that is not a redirect or a retry.
type Error string

func (e Error) Error() string { return string(e) }

// Client sends commands to a cluster. It is safe for concurrent use.
type Client struct {
	seeds   []string
	Timeout time.Duration
	// TLS, if set, encrypts every connection with this configuration.
	TLS *tls.Config
	// Password, if set, is sent with AUTH on every new connection.
	Password string
	// Internal marks connections as coming from another node (INTERNAL),
	// so redirects carry the nodes' internal addresses.
	Internal bool

	mu     sync.Mutex
	leader string // last address that answered without redirecting
	pool   *pool  // open connections, shared with clients made by WithSeeds
}

// pool holds open connections per address for reuse.
type pool struct {
	mu   sync.Mutex
	idle map[string][]*conn
}

// conn is an open, authenticated connection to one node.
type conn struct {
	net.Conn
	reader *bufio.Reader
}

// maxIdlePerAddr bounds the connections kept open to one node.
const maxIdlePerAddr = 16

// New returns a client that starts from the given node addresses.
func New(seeds ...string) *Client {
	return &Client{seeds: seeds, Timeout: 10 * time.Second, pool: &pool{}}
}

// WithSeeds returns a client with the same settings that starts from other
// addresses and shares this client's open connections.
func (c *Client) WithSeeds(seeds ...string) *Client {
	return &Client{seeds: seeds, Timeout: c.Timeout, TLS: c.TLS, Password: c.Password, Internal: c.Internal, pool: c.pool}
}

// Do sends one command, following redirects and retrying transient failures.
func (c *Client) Do(args ...string) (Reply, error) {
	deadline := time.Now().Add(c.Timeout)
	attempt, retries := 0, 0
	addr := c.start(attempt)
	for time.Now().Before(deadline) {
		reply, err := c.roundTrip(addr, args)
		switch {
		case err != nil:
			// Unreachable (for example a redirect to a leader that just
			// died): try the next seed after a short pause.
			attempt++
			addr = c.start(attempt)
			time.Sleep(20 * time.Millisecond)
		case reply.Kind == '-' && strings.HasPrefix(reply.Text, "MOVED "):
			fields := strings.Fields(reply.Text)
			if len(fields) < 3 {
				return Reply{}, Error(reply.Text)
			}
			addr = fields[2]
		case reply.Kind == '-' && strings.HasPrefix(reply.Text, "TRYAGAIN"):
			// Retry, moving on to another node now and then: this one may
			// stay unable to help (for example a replica still catching up).
			retries++
			if retries%3 == 0 {
				attempt++
				addr = c.start(attempt)
			}
			time.Sleep(20 * time.Millisecond)
		default:
			c.mu.Lock()
			c.leader = addr
			c.mu.Unlock()
			if reply.Kind == '-' {
				return reply, Error(reply.Text)
			}
			return reply, nil
		}
	}
	return Reply{}, ErrUnavailable
}

// start picks where to send: the last known leader first, then the seeds in
// turn.
func (c *Client) start(attempt int) string {
	c.mu.Lock()
	leader := c.leader
	c.mu.Unlock()
	if attempt == 0 && leader != "" {
		return leader
	}
	return c.seeds[attempt%len(c.seeds)]
}

// Set writes a value.
func (c *Client) Set(key, value string) error {
	reply, err := c.Do("SET", key, value)
	if err == nil && (reply.Kind != '+' || reply.Text != "OK") {
		err = fmt.Errorf("client: SET replied %+v", reply)
	}
	return err
}

// Get reads a value; ok is false if the key does not exist.
func (c *Client) Get(key string) (value string, ok bool, err error) {
	reply, err := c.Do("GET", key)
	if err != nil {
		return "", false, err
	}
	if reply.Kind != '$' {
		return "", false, fmt.Errorf("client: GET replied %+v", reply)
	}
	return reply.Text, !reply.Nil, nil
}

// Del deletes a key and returns how many keys existed (0 or 1).
func (c *Client) Del(key string) (int64, error) {
	reply, err := c.Do("DEL", key)
	if err == nil && reply.Kind != ':' {
		err = fmt.Errorf("client: DEL replied %+v", reply)
	}
	return reply.Int, err
}

// Status returns one node's STATUS fields (no redirects: it asks that node),
// connecting without TLS or a password.
func Status(addr string) (map[string]string, error) {
	c := New(addr)
	defer c.Close()
	return c.Status(addr)
}

// Status returns one node's STATUS fields (no redirects: it asks that node).
func (c *Client) Status(addr string) (map[string]string, error) {
	reply, err := c.roundTrip(addr, []string{"STATUS"})
	if err != nil {
		return nil, err
	}
	if reply.Kind != '$' {
		return nil, fmt.Errorf("client: STATUS replied %+v", reply)
	}
	fields := map[string]string{}
	for line := range strings.SplitSeq(reply.Text, "\r\n") {
		if name, value, ok := strings.Cut(line, ":"); ok {
			fields[name] = value
		}
	}
	return fields, nil
}

// roundTrip sends one command to addr and reads its reply, on a reused
// connection if one is open (TLS handshakes and AUTH are paid once per
// connection, not per command). A reused connection that fails before any
// reply arrives (the server closed it while idle, or restarted) is replaced
// by a new one and the command sent again, the same resend Do makes after
// any connection error.
func (c *Client) roundTrip(addr string, args []string) (Reply, error) {
	request := encode(args)
	if cn := c.takeIdle(addr); cn != nil {
		reply, err := cn.do(request)
		if err == nil {
			c.putIdle(addr, cn)
			return reply, nil
		}
		cn.Close()
		if !errors.Is(err, errStale) {
			return Reply{}, err
		}
	}
	cn, reply, err := c.dial(addr)
	if err != nil || reply.Kind == '-' {
		return reply, err // unreachable, or AUTH refused (not transient)
	}
	if reply, err = cn.do(request); err != nil {
		cn.Close()
		return Reply{}, err
	}
	c.putIdle(addr, cn)
	return reply, nil
}

// errStale marks a reused connection that failed before any reply arrived.
var errStale = errors.New("client: stale connection")

func (cn *conn) do(request []byte) (Reply, error) {
	_ = cn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := cn.Write(request); err != nil {
		return Reply{}, fmt.Errorf("%w: %v", errStale, err)
	}
	if _, err := cn.reader.Peek(1); err != nil {
		return Reply{}, fmt.Errorf("%w: %v", errStale, err)
	}
	return readReply(cn.reader)
}

// dial opens a connection and authenticates if a password is set. If the
// server refuses the password it returns the error reply (and no conn).
func (c *Client) dial(addr string) (*conn, Reply, error) {
	dialer := &net.Dialer{Timeout: time.Second}
	var raw net.Conn
	var err error
	if c.TLS != nil {
		raw, err = tls.DialWithDialer(dialer, "tcp", addr, c.tlsFor(addr))
	} else {
		raw, err = dialer.Dial("tcp", addr)
	}
	if err != nil {
		return nil, Reply{}, err
	}
	cn := &conn{Conn: raw, reader: bufio.NewReader(raw)}
	if c.Password != "" {
		reply, err := cn.do(encode([]string{"AUTH", c.Password}))
		if err != nil || reply.Kind == '-' {
			cn.Close()
			return nil, reply, err
		}
	}
	if c.Internal {
		if _, err := cn.do(encode([]string{"INTERNAL"})); err != nil {
			cn.Close()
			return nil, Reply{}, err
		}
	}
	return cn, Reply{}, nil
}

func (c *Client) takeIdle(addr string) *conn {
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	list := p.idle[addr]
	if len(list) == 0 {
		return nil
	}
	cn := list[len(list)-1]
	p.idle[addr] = list[:len(list)-1]
	return cn
}

func (c *Client) putIdle(addr string, cn *conn) {
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.idle == nil {
		p.idle = map[string][]*conn{}
	}
	if len(p.idle[addr]) >= maxIdlePerAddr {
		cn.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], cn)
}

// Close closes the open connections (shared with clients made by
// WithSeeds). The client stays usable.
func (c *Client) Close() {
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, list := range p.idle {
		for _, cn := range list {
			cn.Close()
		}
	}
	p.idle = nil
}

func encode(args []string) []byte {
	var request strings.Builder
	fmt.Fprintf(&request, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&request, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return []byte(request.String())
}

// tlsFor returns the TLS configuration for addr, naming the host so that
// configurations that verify host names check the right one.
func (c *Client) tlsFor(addr string) *tls.Config {
	if c.TLS.ServerName != "" || c.TLS.InsecureSkipVerify {
		return c.TLS
	}
	config := c.TLS.Clone()
	if host, _, err := net.SplitHostPort(addr); err == nil {
		config.ServerName = host
	}
	return config
}

func readReply(reader *bufio.Reader) (Reply, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return Reply{}, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if line == "" {
		return Reply{}, errors.New("client: empty reply")
	}
	reply := Reply{Kind: line[0], Text: line[1:]}
	switch reply.Kind {
	case '+', '-':
		return reply, nil
	case ':':
		reply.Int, err = strconv.ParseInt(reply.Text, 10, 64)
		return reply, err
	case '$':
		length, err := strconv.Atoi(reply.Text)
		if err != nil {
			return Reply{}, err
		}
		if length < 0 {
			reply.Nil, reply.Text = true, ""
			return reply, nil
		}
		data := make([]byte, length+2)
		if _, err := io.ReadFull(reader, data); err != nil {
			return Reply{}, err
		}
		reply.Text = string(data[:length])
		return reply, nil
	default:
		return Reply{}, fmt.Errorf("client: unsupported reply %q", line)
	}
}
