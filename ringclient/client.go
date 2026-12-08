package ringclient

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// DefaultRequestTimeout is how long a call waits for its answer when Options.RequestTimeout is
// zero. A server bounds its own work below it so a default client reads the server's answer.
const DefaultRequestTimeout = 30 * time.Second

const (
	defaultDialTimeout    = 10 * time.Second
	defaultRequestTimeout = DefaultRequestTimeout
	clientName            = "ringclient"
)

// errClosed is why a Client that Close was called on refuses calls.
var errClosed = errors.New("ringclient: the client is closed")

// authFailure is the body of an AUTH_FAIL frame.
type authFailure struct {
	Reason  uint8  `bson:"reason"`
	Message string `bson:"message,omitempty"`
}

// Client is one authenticated connection to a node. It is safe for concurrent use: requests
// from many goroutines are pipelined on the connection and each reply is matched to its
// request by request id.
type Client struct {
	opts Options
	conn net.Conn

	writeLock sync.Mutex

	state   sync.Mutex
	pending map[[16]byte]chan *transport.Frame
	failure error // why the connection ended; set once, under state

	reader sync.WaitGroup

	idPrefix  [8]byte
	idCounter atomic.Uint64

	headerLock sync.Mutex
	headers    map[string]BucketInfo

	// passwordMinLength is what the server reported at login, read after its server-final
	// checked; it is set before Dial returns.
	passwordMinLength int
}

func trustPolicy(opts Options) (transport.TrustPolicy, error) {
	var pinned []string
	for _, fingerprint := range append([]string{opts.Fingerprint}, opts.Fingerprints...) {
		if fingerprint != "" {
			pinned = append(pinned, fingerprint)
		}
	}
	switch {
	case len(pinned) > 0:
		return transport.TrustPolicy{Expected: pinned}, nil
	case opts.Insecure:
		return transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "ringclient Options.Insecure, local development only"}}, nil
	}
	return transport.TrustPolicy{}, errors.New("ringclient: Options trusts no server. Set Fingerprint to the value the server prints when it starts, " +
		"or set Insecure for a node you started yourself on this machine (it skips certificate checks and is for local development only)")
}

// Dial connects to opts.Addr over TLS, logs in and returns the ready client. The context
// bounds the connect and the login only; it does not outlive the call.
func Dial(ctx context.Context, opts Options) (*Client, error) {
	if opts.Login == nil {
		return nil, errors.New("ringclient: Options has no Login. Make one with ringclient.NewLogin(user, password) and share it between every Dial")
	}
	// An ended login fails at once: no connection, no round trip.
	if err := opts.Login.endedError(); err != nil {
		return nil, err
	}
	trust, err := trustPolicy(opts)
	if err != nil {
		return nil, err
	}
	tlsConfig, err := transport.MakeClientTLSConfig("", "", trust, opts.Addr)
	if err != nil {
		return nil, fmt.Errorf("ringclient: building the TLS config for %s: %w", opts.Addr, err)
	}
	timeout := opts.DialTimeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := tls.Dialer{NetDialer: &net.Dialer{}, Config: tlsConfig}
	raw, err := dialer.DialContext(dialCtx, "tcp", opts.Addr)
	if err != nil {
		return nil, fmt.Errorf("ringclient: connecting to %s: %w. Check that hoarddb-server is running there and, with Fingerprint, that it matches the one the server printed", opts.Addr, err)
	}
	client := &Client{opts: opts, conn: raw, pending: map[[16]byte]chan *transport.Frame{}, headers: map[string]BucketInfo{}}
	if _, err := rand.Read(client.idPrefix[:]); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("ringclient: reading random bytes for request ids: %w", err)
	}
	reader := bufio.NewReader(raw)
	if err := client.login(dialCtx, reader); err != nil {
		_ = raw.Close()
		return nil, err
	}
	client.reader.Add(1)
	go client.readLoop(reader)
	return client, nil
}

// login runs the login exchange before the reader goroutine starts, so it reads the replies
// itself.
func (c *Client) login(ctx context.Context, reader *bufio.Reader) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("ringclient: setting the login deadline: %w", err)
		}
		defer func() { _ = c.conn.SetDeadline(time.Time{}) }()
	}
	roundTrip := func(op transport.Opcode, payload []byte) (*transport.Frame, error) {
		if _, err := c.conn.Write(transport.NewFrame(op, payload).Encode()); err != nil {
			return nil, fmt.Errorf("sending %s: %w", op, err)
		}
		reply, err := transport.DecodeFrame(reader)
		if err != nil {
			return nil, fmt.Errorf("reading the answer to %s: %w", op, err)
		}
		return reply, nil
	}
	result, err := c.opts.Login.Exchange(ctx, c.opts.Addr, roundTrip)
	if err != nil {
		return err
	}
	c.passwordMinLength = result.PasswordMinLength
	return nil
}

// PasswordMinLength is the shortest new password, in characters, the server accepts
// (its HOARDDB_PASSWORD_MIN_LENGTH), as it reported at login; 0 when it reported none. The server
// never receives a password, only the credential derived from it, so it cannot measure one: a
// caller that takes a new password for [Client.CreateUser] or [Client.AlterUser] checks it here.
func (c *Client) PasswordMinLength() int { return c.passwordMinLength }

// NextRequestID returns a request id no other request of this client uses: 8 random bytes
// chosen at Dial and an 8-byte counter. Keep it to retry a write with [WithRequestID].
func (c *Client) NextRequestID() [16]byte {
	var id [16]byte
	copy(id[:8], c.idPrefix[:])
	binary.BigEndian.PutUint64(id[8:], c.idCounter.Add(1))
	return id
}

// readLoop hands every reply frame to the request that is waiting for it. It exits when the
// connection ends, and Close waits for it.
func (c *Client) readLoop(reader *bufio.Reader) {
	defer c.reader.Done()
	for {
		frame, err := transport.DecodeFrame(reader)
		if err != nil {
			c.fail(fmt.Errorf("ringclient: the connection to %s ended: %w", c.opts.Addr, err))
			return
		}
		c.state.Lock()
		waiter, ok := c.pending[frame.RequestID]
		delete(c.pending, frame.RequestID)
		c.state.Unlock()
		if ok {
			waiter <- frame // buffered, and this goroutine is its only sender
		}
	}
}

// fail records why the connection ended and wakes every waiter. Only the first reason is kept.
func (c *Client) fail(reason error) {
	c.state.Lock()
	if c.failure == nil {
		c.failure = reason
	}
	waiters := c.pending
	c.pending = map[[16]byte]chan *transport.Frame{}
	c.state.Unlock()
	for _, waiter := range waiters {
		close(waiter) // removed from the map above, so the reader can no longer send on it
	}
	_ = c.conn.Close()
}

// endedError is what a call gets once the connection is over.
func (c *Client) endedError() error {
	c.state.Lock()
	defer c.state.Unlock()
	if c.failure == nil {
		return errClosed
	}
	return c.failure
}

// Close ends the connection, wakes every request still waiting (they fail with an error) and
// waits for the reader goroutine to exit. It is safe to call more than once.
func (c *Client) Close() error {
	c.fail(errClosed)
	c.reader.Wait()
	return nil
}

// roundtrip sends one frame under id and waits for the frame that answers it.
func (c *Client) roundtrip(ctx context.Context, op transport.Opcode, id [16]byte, payload []byte) (*transport.Frame, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := c.opts.RequestTimeout
		if timeout <= 0 {
			timeout = defaultRequestTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	waiter := make(chan *transport.Frame, 1)
	c.state.Lock()
	if c.failure != nil {
		failure := c.failure
		c.state.Unlock()
		return nil, failure
	}
	if _, inFlight := c.pending[id]; inFlight {
		c.state.Unlock()
		return nil, fmt.Errorf("ringclient: request id %x is already in flight on this client; ids must be unique among the requests waiting for an answer", id)
	}
	c.pending[id] = waiter
	c.state.Unlock()

	if err := c.write(ctx, transport.NewFrameWithID(op, id, payload)); err != nil {
		c.forget(id)
		return nil, err
	}
	select {
	case frame, ok := <-waiter:
		if !ok {
			return nil, c.endedError()
		}
		return frame, nil
	case <-ctx.Done():
		c.forget(id)
		return nil, fmt.Errorf("ringclient: no answer to %s (request id %x) before the deadline, so the server may or may not have applied it. "+
			"To retry a write safely, pass WithRequestID(%x): %w", op, id, id, ctx.Err())
	}
}

func (c *Client) forget(id [16]byte) {
	c.state.Lock()
	delete(c.pending, id)
	c.state.Unlock()
}

// write sends one frame. A write that fails or times out may have sent half a frame, so the
// connection is ended: the stream cannot be trusted afterwards.
func (c *Client) write(ctx context.Context, frame *transport.Frame) error {
	c.writeLock.Lock()
	defer c.writeLock.Unlock()
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetWriteDeadline(deadline); err != nil {
			c.fail(fmt.Errorf("ringclient: setting the write deadline on the connection to %s: %w", c.opts.Addr, err))
			return c.endedError()
		}
	}
	if _, err := c.conn.Write(frame.Encode()); err != nil {
		c.fail(fmt.Errorf("ringclient: writing to %s: %w", c.opts.Addr, err))
		return c.endedError()
	}
	return nil
}

// call sends a request and returns the payload of its RING_REPLY, or the server's refusal as
// an *Error.
func (c *Client) call(ctx context.Context, op transport.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	frame, err := c.roundtrip(ctx, op, id, payload)
	if err != nil {
		return nil, err
	}
	switch frame.Opcode {
	case transport.OpRingReply:
		return frame.Payload, nil
	case transport.OpError:
		return nil, refusalError(frame.Payload)
	}
	return nil, frameError(frame.Opcode, op.String())
}
