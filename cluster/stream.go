package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
	"github.com/hoarddb/hoarddb-server/transport"
)

// handshakeTimeout bounds how long an inbound connection may take to present
// its handshake before it is dropped.
const handshakeTimeout = 5 * time.Second

// Defaults of the Raft channel's bounds; config.DefaultClusterConfig carries the same
// numbers and a test keeps the two equal (this package cannot import config).
const (
	defaultRaftMaxConns = 64
	defaultRaftIdle     = 2 * time.Minute
)

// RaftLimits bound what the Raft channel holds for peers that have connected. A zero field
// takes its default.
type RaftLimits struct {
	// MaxConns is the most inbound connections held at once, handshaking or admitted; one
	// past it is closed at accept. Each connection carries one RPC at a time, so this
	// also bounds the Raft frames in flight. One source address may hold at most a quarter
	// of it (two at least) before its handshake passes, so a silent source cannot hold
	// every slot for the handshake timeout and refill them.
	MaxConns int
	// Idle is how long an admitted connection may stay silent before it is closed. It is
	// refreshed by every read, so a leader's heartbeats keep a healthy connection open; a
	// peer that went quiet loses it, and the library redials on its next RPC.
	Idle time.Duration
}

func (l RaftLimits) withDefaults() RaftLimits {
	if l.MaxConns <= 0 {
		l.MaxConns = defaultRaftMaxConns
	}
	if l.Idle <= 0 {
		l.Idle = defaultRaftIdle
	}
	return l
}

// localIdentity is what this node says about itself in a handshake.
type localIdentity struct {
	NodeID          string
	Incarnation     uint64
	ClusterID       [16]byte
	Epoch, StateSeq uint64
	// DataAddr is the address this node tells its peers to dial; the cluster-mismatch refusal names it
	// as the seed address the other node should be joined through.
	DataAddr string
	// Range is the state-level range this node declares in every handshake.
	Range StateRange
}

// streamHooks lets the stream layer read the committed state without owning it.
type streamHooks struct {
	local func() localIdentity
	// committedIncarnation reports the incarnation the cluster committed for a
	// node id, and whether the id is a member at all.
	committedIncarnation func(id string) (uint64, bool)
	// admit, when set, is the stricter admission of a node that binds keys to members; it
	// runs after the handshake rules, with the peer's authenticated fingerprint filled in.
	admit func(transport.Handshake) error
}

// streamLayer is the Raft channel: a listener whose connections each begin
// with the 60-byte handshake. The handshake is read here, so the library's
// stream starts after it.
type streamLayer struct {
	listener net.Listener
	hooks    streamHooks
	limits   RaftLimits
	log      hclog.Logger
	// dial opens an outbound connection; nil dials plain TCP.
	dial func(addr string, timeout time.Duration) (net.Conn, error)

	accepted chan net.Conn
	done     chan struct{}
	// leaving is closed by endOutbound: every dial in flight gives up and no new one starts.
	leaving     chan struct{}
	leavingOnce sync.Once
	wg          sync.WaitGroup
	// handlers counts the connections handed to the library that it has not closed yet. Its
	// transport serves each on a goroutine Raft shutdown does not wait for, and that goroutine
	// answers a heartbeat by writing the term to the stable store, so Close waits for them before
	// the caller closes the store.
	handlers sync.WaitGroup
	mu       sync.Mutex
	live     map[*trackedConn]struct{}
	// forgetSeq counts closeFrom calls and forgotten records the count at each member's latest
	// one, so an admission that began before a removal can tell the removal landed while it ran.
	forgetSeq uint64
	forgotten map[string]uint64
	// dialing is the dials in flight: closing a key gives that dial up (dropDialed).
	dialing map[chan struct{}]hraft.ServerAddress
	inbound int
	// unidentified counts, per source address, the inbound connections whose handshake has not
	// passed yet; an admitted member does not count against it.
	unidentified *transport.AddressShare
	closed       bool
	closeOnce    sync.Once
	closeErr     error
}

func newStreamLayer(listener net.Listener, hooks streamHooks, limits RaftLimits, log hclog.Logger) *streamLayer {
	layer := &streamLayer{
		listener: listener, hooks: hooks, limits: limits.withDefaults(), log: log,
		accepted: make(chan net.Conn), done: make(chan struct{}), leaving: make(chan struct{}), live: make(map[*trackedConn]struct{}), forgotten: make(map[string]uint64),
		dialing:      make(map[chan struct{}]hraft.ServerAddress),
		unidentified: transport.NewAddressShare(max(2, limits.withDefaults().MaxConns/4)),
	}
	return layer
}

// start begins accepting. It is separate from newStreamLayer so a caller can finish wiring what the
// admit hook reads (Raft.stream, the dial) before the first connection reaches it.
func (s *streamLayer) start() {
	s.wg.Add(1)
	go s.acceptLoop()
}

func (s *streamLayer) acceptLoop() {
	defer s.wg.Done()
	for {
		raw, err := s.listener.Accept()
		if err != nil {
			return
		}
		release, ok := s.unidentified.Admit(transport.ShareKey(raw.RemoteAddr()))
		if !ok {
			_ = raw.Close() // best-effort: this address holds its share; a member's handshake passes at once
			continue
		}
		conn, err := s.track(raw, true)
		if err != nil {
			release()
		}
		if errors.Is(err, errTooManyRaftConns) {
			continue // the peer redials after its backoff
		}
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.admit(conn, release)
	}
}

// admit reads and checks one handshake, then hands the connection on or
// closes it. releaseShare frees the connection's place in its address's share once the
// handshake has passed, or when admit returns.
func (s *streamLayer) admit(conn net.Conn, releaseShare func()) {
	defer s.wg.Done()
	var once sync.Once
	identified := func() { once.Do(releaseShare) }
	defer identified()
	admitted := false
	defer func() {
		if !admitted {
			_ = conn.Close() // best-effort: the peer was refused or is gone
		}
	}()
	if err := conn.SetReadDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return
	}
	hello, err := transport.ReadHandshake(conn)
	s.mu.Lock()
	checkedAt := s.forgetSeq
	s.mu.Unlock()
	if err == nil {
		hello.PeerFingerprint = transport.ConnFingerprint(conn)
		err = s.checkInbound(hello)
		if err == nil && s.hooks.admit != nil {
			err = s.hooks.admit(hello)
		}
	}
	var ranged *rangeRefusal
	if errors.As(err, &ranged) {
		// checkStateRange already logged it, once a minute per member.
		s.log.Debug("refused raft connection", "remote", conn.RemoteAddr().String(), "reason", err.Error())
		return
	}
	if err != nil {
		s.log.Warn("refused raft connection", "remote", conn.RemoteAddr().String(), "reason", err.Error())
		return
	}
	// Every read from here on refreshes the idle deadline. The handlers count is taken while this
	// goroutine is still counted in s.wg, so Close's handlers.Wait comes after every Add.
	if tracked, ok := conn.(*trackedConn); ok {
		s.mu.Lock()
		tracked.admittedAs = hello.NodeID
		removed := s.forgotten[hello.NodeID] > checkedAt
		s.mu.Unlock()
		if removed {
			// The member was removed while this handshake was being checked, so closeFrom found
			// no label to close; refuse here, the member redials and AdmitPeer refuses it.
			s.log.Warn("refused raft connection", "remote", conn.RemoteAddr().String(), "reason", "member "+hello.NodeID+" was removed during its handshake")
			return
		}
	}
	identified()
	s.handlers.Add(1)
	select {
	case s.accepted <- newIdleConn(conn, s.limits.Idle, s.handlers.Done, hello.NodeID):
		admitted = true
	case <-s.done:
		s.handlers.Done()
	}
}

// checkInbound applies the handshake rules. A cluster id that differs is
// refused only when both sides know theirs: a joiner learns its id from the
// log it has not received yet, so a zero id is accepted from either side. An incarnation older than the committed one is
// a stopped process speaking for a replaced identity.
func (s *streamLayer) checkInbound(hello transport.Handshake) error {
	if hello.Channel != transport.HandshakeChannelRaft {
		return fmt.Errorf("channel %d is not the raft channel", hello.Channel)
	}
	return s.checkIdentity(hello)
}

// checkIdentity is the part of the handshake rules that holds on every channel.
func (s *streamLayer) checkIdentity(hello transport.Handshake) error {
	local := s.hooks.local()
	zero := [16]byte{}
	if local.ClusterID != zero && hello.ClusterID != zero && !bytes.Equal(local.ClusterID[:], hello.ClusterID[:]) {
		return &Error{Code: CodeClusterMismatch, Message: CodeClusterMismatch.Text(CondClusterMismatch, map[string]string{
			"node": hello.NodeID, "node_cluster": fmt.Sprintf("%x", hello.ClusterID[:4]), "this_cluster": fmt.Sprintf("%x", local.ClusterID[:4]),
			"seed_addr": local.DataAddr,
		})}
	}
	if committed, known := s.hooks.committedIncarnation(hello.NodeID); known {
		return hello.CheckIncarnation(committed)
	}
	return nil
}

// handlerDrainTimeout bounds how long Close waits for the library to finish with the connections
// it was handed. A handler returns within one store write once its connection is closed, so the
// bound is only reached by a handler that is stuck.
const handlerDrainTimeout = 5 * time.Second

// errTooManyRaftConns is the internal refusal of a connection past RaftLimits.MaxConns.
var errTooManyRaftConns = errors.New("raft channel is at its connection limit")

// trackedConn removes itself from the layer when closed.
type trackedConn struct {
	net.Conn
	layer   *streamLayer
	inbound bool
	// dialed is the address this node dialled; empty on a connection it accepted. It is set
	// before the library sees the connection, under the layer's lock, which is also how it is read.
	dialed hraft.ServerAddress
	// admittedAs is the node id this inbound connection was admitted for, guarded by the layer's
	// lock; empty until the handshake passes.
	admittedAs string
	once       sync.Once
}

// idleConn closes a connection that stays silent: every read arms the idle deadline first. It is
// the connection the library holds; its Close is the library's handler finishing with it. Every
// request the library reads from it has passed the sender gate.
type idleConn struct {
	net.Conn
	idle     time.Duration
	release  func()
	once     sync.Once
	requests *senderGate
}

// newIdleConn wraps an admitted connection for the library: requests on it must name admittedAs.
func newIdleConn(conn net.Conn, idle time.Duration, release func(), admittedAs string) *idleConn {
	c := &idleConn{Conn: conn, idle: idle, release: release}
	c.requests = newSenderGate(readerFunc(c.readArmed), admittedAs)
	return c
}

// readerFunc is a function that reads like an io.Reader.
type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// Close closes the connection and, the first time, tells the layer the library is done with it.
func (c *idleConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

// Read hands the library the next bytes of requests the sender gate let through.
func (c *idleConn) Read(p []byte) (int, error) { return c.requests.Read(p) }

// readArmed arms the idle deadline, then reads from the connection.
func (c *idleConn) readArmed(p []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(c.idle)); err != nil {
		return 0, fmt.Errorf("arm raft idle deadline: %w", err)
	}
	return c.Conn.Read(p)
}

// Unwrap returns the connection underneath, so the peer's TLS identity can be read.
func (c *idleConn) Unwrap() net.Conn { return c.Conn }

// Unwrap returns the connection underneath, so the peer's TLS identity can be read.
func (c *trackedConn) Unwrap() net.Conn { return c.Conn }

// Close closes the connection once and forgets it.
func (c *trackedConn) Close() error {
	var err error
	c.once.Do(func() {
		c.layer.mu.Lock()
		delete(c.layer.live, c)
		if c.inbound {
			c.layer.inbound--
		}
		c.layer.mu.Unlock()
		err = c.Conn.Close()
	})
	return err
}

// track registers a connection so Close can end it. The library keeps
// pooled connections open after its transport shuts down, and a peer's
// reader goroutine lives as long as the connection does. It closes raw and
// returns net.ErrClosed once the layer is closed, and errTooManyRaftConns for an
// inbound connection past the limit.
func (s *streamLayer) track(raw net.Conn, inbound bool) (*trackedConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = raw.Close() // best-effort: the layer is shutting down
		return nil, net.ErrClosed
	}
	if inbound && s.inbound >= s.limits.MaxConns {
		_ = raw.Close() // best-effort: over the cap
		return nil, errTooManyRaftConns
	}
	conn := &trackedConn{Conn: raw, layer: s, inbound: inbound}
	if inbound {
		s.inbound++
	}
	s.live[conn] = struct{}{}
	return conn, nil
}

// Accept returns the next connection that passed its handshake.
func (s *streamLayer) Accept() (net.Conn, error) {
	select {
	case conn := <-s.accepted:
		return conn, nil
	case <-s.done:
		return nil, net.ErrClosed
	}
}

// Dial opens a connection and sends this node's handshake first. A dial still in flight when
// the node stops (endOutbound), or when dropDialed gives the peer up, ends at once: the library
// waits for every call it has out and cannot abort one, so a peer that has stopped answering
// would hold it for the whole dial timeout.
func (s *streamLayer) Dial(address hraft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	dial := s.dial
	if dial == nil {
		dial = func(addr string, timeout time.Duration) (net.Conn, error) {
			return net.DialTimeout("tcp", addr, timeout)
		}
	}
	type dialOutcome struct {
		conn net.Conn
		err  error
	}
	givenUp := make(chan struct{})
	s.mu.Lock()
	s.dialing[givenUp] = address
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.dialing, givenUp)
		s.mu.Unlock()
	}()
	landed := make(chan dialOutcome)
	waited := make(chan struct{})
	defer close(waited)
	go func() { // exits when the dial returns, at the latest after its timeout
		conn, err := dial(string(address), timeout)
		select {
		case landed <- dialOutcome{conn: conn, err: err}:
		case <-waited:
			if err == nil {
				_ = conn.Close() // best-effort: nobody is waiting for this connection any more
			}
		}
	}()
	var dialed net.Conn
	select {
	case outcome := <-landed:
		if outcome.err != nil {
			return nil, fmt.Errorf("dial raft peer %s: %w", address, outcome.err)
		}
		dialed = outcome.conn
	case <-s.leaving:
		return nil, fmt.Errorf("dial raft peer %s: %w", address, net.ErrClosed)
	case <-givenUp:
		return nil, fmt.Errorf("dial raft peer %s: given up, the peer is not answering: %w", address, net.ErrClosed)
	}
	conn, err := s.track(dialed, false)
	if err != nil {
		return nil, fmt.Errorf("dial raft peer %s: %w", address, err)
	}
	// track already put the connection in s.live, where endOutbound reads dialed under s.mu.
	s.mu.Lock()
	conn.dialed = address
	s.mu.Unlock()
	local := s.hooks.local()
	raw, err := local.Range.Stamp(transport.Handshake{
		Channel: transport.HandshakeChannelRaft, ClusterID: local.ClusterID, Epoch: local.Epoch,
		StateSeq: local.StateSeq, SentAtNs: time.Now().UnixNano(), Incarnation: local.Incarnation, NodeID: local.NodeID,
	}).Encode()
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return nil, errors.Join(fmt.Errorf("set handshake deadline: %w", err), conn.Close())
	}
	if _, err := conn.Write(raw); err != nil {
		return nil, errors.Join(fmt.Errorf("send raft handshake to %s: %w", address, err), conn.Close())
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return nil, errors.Join(fmt.Errorf("clear handshake deadline: %w", err), conn.Close())
	}
	return conn, nil
}

// answers reports whether the peer at address completes a new connection, handshake included,
// within the bound. A peer whose process is frozen still accepts in its kernel, so only a
// connection that needed its answer tells the two apart.
func (s *streamLayer) answers(address hraft.ServerAddress, within time.Duration) error {
	conn, err := s.Dial(address, within)
	if err != nil {
		return err
	}
	if err := conn.Close(); err != nil {
		return fmt.Errorf("close the connection that showed raft peer %s answers: %w", address, err)
	}
	return nil
}

// dropDialed closes every connection this node dialled to address and gives up every dial to it
// that is in flight, which fails whatever call the library has waiting on the peer. The library
// cannot abort a call to a peer that stopped answering; it redials on its next heartbeat.
func (s *streamLayer) dropDialed(address hraft.ServerAddress) {
	s.mu.Lock()
	var dialed []*trackedConn
	for conn := range s.live {
		if conn.dialed == address {
			dialed = append(dialed, conn)
		}
	}
	for givenUp, to := range s.dialing {
		if to == address {
			close(givenUp)
			delete(s.dialing, givenUp)
		}
	}
	s.mu.Unlock()
	for _, conn := range dialed {
		_ = conn.Close() // best-effort: the close is the point, the peer is not answering
	}
}

// endOutbound closes every connection this node dialled and gives up every dial, now and from
// now on, which fails every call the library has out. A stop does it between signalling the
// library's shutdown and waiting for it: the shutdown waits for those calls, and one to a peer
// that has stopped answering would hold it for the transport's whole timeout. The connections
// this node accepted stay: the library's handlers of those are released by the library's own
// transport when its shutdown completes, and Close waits for them after that.
func (s *streamLayer) endOutbound() {
	s.leavingOnce.Do(func() { close(s.leaving) })
	s.mu.Lock()
	var dialed []*trackedConn
	for conn := range s.live {
		if conn.dialed != "" {
			dialed = append(dialed, conn)
		}
	}
	s.mu.Unlock()
	for _, conn := range dialed {
		_ = conn.Close() // best-effort: the node is stopping
	}
}

// Close stops accepting, drops connections still in their handshake and waits
// for every goroutine of the layer and for the library's handler of every connection it
// accepted, so the caller can close the stable store after it.
func (s *streamLayer) Close() error {
	s.closeOnce.Do(func() {
		s.leavingOnce.Do(func() { close(s.leaving) })
		close(s.done)
		s.closeErr = s.listener.Close()
		s.mu.Lock()
		s.closed = true
		open := make([]*trackedConn, 0, len(s.live))
		for conn := range s.live {
			open = append(open, conn)
		}
		s.mu.Unlock()
		for _, conn := range open {
			_ = conn.Close() // best-effort: ends the peer's reader and our handshake read
		}
		s.wg.Wait()
		// The closes above fail every handler's next read or write, so each returns and closes
		// its connection; one answering a heartbeat finishes its store write first. The wait is
		// bounded so a handler that never returns cannot hold a node's shutdown forever.
		drained := make(chan struct{})
		go func() { // exits when the last handler returns
			s.handlers.Wait()
			close(drained)
		}()
		select {
		case <-drained:
		case <-time.After(handlerDrainTimeout):
			s.log.Warn("raft connection handlers still running after the stream layer closed", "waited", handlerDrainTimeout.String())
		}
	})
	return s.closeErr
}

// Addr is the listener's address.
func (s *streamLayer) Addr() net.Addr { return s.listener.Addr() }

// closeFrom closes every inbound connection admitted as node id and reports how many. A
// connection is admitted once, at its handshake, so a member removed afterwards would
// otherwise keep serving Raft requests on the connections it already holds.
func (s *streamLayer) closeFrom(id string) int {
	s.mu.Lock()
	s.forgetSeq++
	s.forgotten[id] = s.forgetSeq
	var gone []*trackedConn
	for conn := range s.live {
		if conn.inbound && conn.admittedAs == id {
			gone = append(gone, conn)
		}
	}
	s.mu.Unlock()
	for _, conn := range gone {
		_ = conn.Close() // best-effort: the connection may already be ending
	}
	return len(gone)
}

// inboundFrom counts the inbound connections admitted as node id.
func (s *streamLayer) inboundFrom(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	held := 0
	for conn := range s.live {
		if conn.inbound && conn.admittedAs == id {
			held++
		}
	}
	return held
}
