// Package client is a small cluster-aware RESP client: it follows MOVED
// redirects to the leader and retries TRYAGAIN replies and unreachable
// nodes until its timeout.
package client

import (
	"bufio"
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

	mu     sync.Mutex
	leader string // last address that answered without redirecting
}

// New returns a client that starts from the given node addresses.
func New(seeds ...string) *Client {
	return &Client{seeds: seeds, Timeout: 10 * time.Second}
}

// Do sends one command, following redirects and retrying transient failures.
func (c *Client) Do(args ...string) (Reply, error) {
	deadline := time.Now().Add(c.Timeout)
	attempt, retries := 0, 0
	addr := c.start(attempt)
	for time.Now().Before(deadline) {
		reply, err := roundTrip(addr, args)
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

// Status returns one node's STATUS fields (no redirects: it asks that node).
func Status(addr string) (map[string]string, error) {
	reply, err := roundTrip(addr, []string{"STATUS"})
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

func roundTrip(addr string, args []string) (Reply, error) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return Reply{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var request strings.Builder
	fmt.Fprintf(&request, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&request, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.WriteString(conn, request.String()); err != nil {
		return Reply{}, err
	}
	return readReply(bufio.NewReader(conn))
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
