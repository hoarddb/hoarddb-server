package transport

import (
	"bufio"
	"crypto/ed25519"
	"crypto/tls"
	"net"
	"sync"
	"time"
)

// PeerMux splits the connections of one internode listener by the channel byte of the
// HDPX handshake, so a node keeps one port for all four channels. It reads no more than
// the handshake's first six bytes; the connection is then handed on with those bytes
// still unread, so each channel's server reads its own handshake as before.
//
// Cost: one accept goroutine for the mux, one short-lived goroutine per connection until
// its channel byte arrives, and no state per peer, database or bucket.
type PeerMux struct {
	base   net.Listener
	routes [HandshakeChannelIdentity + 1]*muxListener
	peek   time.Duration
	// pending holds one token per connection in the routing step.
	pending chan struct{}
	// perAddress counts the routing-step connections of each source address (an IPv6
	// /64 is one address), so one address cannot take the whole step.
	perAddress *AddressShare

	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// Defaults of the mux's bounds; config.DefaultClusterConfig carries the same numbers.
const (
	// muxPeekTimeout bounds how long a new connection may take to send its channel byte,
	// and how long a routed one waits for its channel's server to accept it.
	muxPeekTimeout = 5 * time.Second
	// muxMaxPending is the most connections the mux holds before they are routed.
	muxMaxPending = 128
)

// PeerMuxLimits bound what the mux holds for connections that have not yet been routed,
// which is everything an unauthenticated caller can make it hold. A zero field takes its
// default.
type PeerMuxLimits struct {
	// MaxPending is the most connections in the routing step at once (reading the
	// channel byte, or waiting for the channel's server); one past it is closed at accept.
	MaxPending int
	// PeekTimeout bounds the routing step of one connection.
	PeekTimeout time.Duration
}

// NewPeerMux starts routing base with the default limits. Close the mux, not base.
func NewPeerMux(base net.Listener) *PeerMux { return NewPeerMuxWithLimits(base, PeerMuxLimits{}) }

// NewPeerMuxWithLimits is NewPeerMux with explicit limits.
func NewPeerMuxWithLimits(base net.Listener, limits PeerMuxLimits) *PeerMux {
	if limits.MaxPending <= 0 {
		limits.MaxPending = muxMaxPending
	}
	if limits.PeekTimeout <= 0 {
		limits.PeekTimeout = muxPeekTimeout
	}
	mux := &PeerMux{base: base, peek: limits.PeekTimeout, pending: make(chan struct{}, limits.MaxPending), perAddress: NewAddressShare(max(2, limits.MaxPending/4))}
	for channel := HandshakeChannelData; channel <= HandshakeChannelIdentity; channel++ {
		mux.routes[channel] = &muxListener{addr: base.Addr(), conns: make(chan net.Conn), done: make(chan struct{}), wait: limits.PeekTimeout}
	}
	mux.wg.Add(1)
	go mux.acceptLoop()
	return mux
}

// Listener returns the listener that yields the connections whose handshake names ch.
func (m *PeerMux) Listener(ch Channel) net.Listener { return m.routes[byte(ch)] }

// Addr is the shared address.
func (m *PeerMux) Addr() net.Addr { return m.base.Addr() }

// Close stops accepting, closes the per-channel listeners and waits for the goroutines.
func (m *PeerMux) Close() error {
	m.closeOnce.Do(func() {
		m.closeErr = m.base.Close()
		for _, route := range m.routes {
			if route != nil {
				route.shut()
			}
		}
		m.wg.Wait()
	})
	return m.closeErr
}

func (m *PeerMux) acceptLoop() {
	defer m.wg.Done()
	for {
		raw, err := m.base.Accept()
		if err != nil {
			return
		}
		release, ok := m.perAddress.Admit(ShareKey(raw.RemoteAddr()))
		if !ok {
			markShed(raw)
			_ = raw.Close() // best-effort: this address holds its share; a member identifies itself at once
			continue
		}
		select {
		case m.pending <- struct{}{}:
		default:
			release()
			markShed(raw)
			_ = raw.Close() // best-effort: the routing step is full; the peer redials after its backoff
			continue
		}
		m.wg.Add(1)
		go m.route(raw, release)
	}
}

// route reads the channel byte and hands the connection to that channel's listener.
func (m *PeerMux) route(raw net.Conn, release func()) {
	defer m.wg.Done()
	defer release()
	defer func() { <-m.pending }()
	if err := raw.SetReadDeadline(time.Now().Add(m.peek)); err != nil {
		_ = raw.Close() // best-effort: the connection is unusable
		return
	}
	reader := bufio.NewReaderSize(raw, HandshakeBytes+maxHandshakeNodeID)
	head, err := reader.Peek(6)
	if err != nil || head[5] < HandshakeChannelData || head[5] > HandshakeChannelIdentity {
		countInternodeFailure(raw)
		_ = raw.Close() // best-effort: not a hoardDB node, or silent
		return
	}
	if err := raw.SetReadDeadline(time.Time{}); err != nil {
		_ = raw.Close() // best-effort: the connection is unusable
		return
	}
	conn := &peekedConn{Conn: raw, reader: reader}
	if !m.routes[head[5]].offer(conn) {
		_ = raw.Close() // best-effort: the channel's listener is closed
	}
}

// peekedConn replays the bytes the mux buffered before the connection's owner reads.
type peekedConn struct {
	net.Conn
	reader *bufio.Reader
}

// Read implements net.Conn over the buffered reader.
func (c *peekedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// muxListener is the net.Listener of one channel.
type muxListener struct {
	addr      net.Addr
	conns     chan net.Conn
	done      chan struct{}
	wait      time.Duration
	closeOnce sync.Once
}

func (l *muxListener) offer(conn net.Conn) bool {
	wait := time.NewTimer(l.wait)
	defer wait.Stop()
	select {
	case l.conns <- conn:
		return true
	case <-l.done:
		return false
	case <-wait.C:
		return false // nobody serves this channel on this node
	}
}

func (l *muxListener) shut() { l.closeOnce.Do(func() { close(l.done) }) }

// Accept returns the next connection routed to this channel.
func (l *muxListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close ends this channel's listener; the mux keeps serving the others.
func (l *muxListener) Close() error {
	l.shut()
	return nil
}

// Addr is the shared address.
func (l *muxListener) Addr() net.Addr { return l.addr }

// Unwrap returns the connection the buffered reader sits on.
func (c *peekedConn) Unwrap() net.Conn { return c.Conn }

// ConnFingerprint is the fingerprint of the ed25519 certificate the TLS peer of conn
// presented, looking through the mux's and the stream layer's wrappers. It is empty when
// no TLS connection is underneath, or its peer presented no ed25519 certificate.
func ConnFingerprint(conn net.Conn) string {
	if pub := ConnPublicKey(conn); pub != nil {
		return Fingerprint(pub)
	}
	return ""
}

// ConnPublicKey is the ed25519 key of the certificate the TLS peer of conn presented, looking
// through the same wrappers as ConnFingerprint. The TLS handshake proved the peer holds its
// private half. It is nil when no TLS connection is underneath, or its peer presented no ed25519
// certificate.
func ConnPublicKey(conn net.Conn) ed25519.PublicKey {
	for conn != nil {
		if secured, ok := conn.(*tls.Conn); ok {
			certs := secured.ConnectionState().PeerCertificates
			if len(certs) == 0 {
				return nil
			}
			pub, _ := certs[0].PublicKey.(ed25519.PublicKey)
			return pub
		}
		inner, ok := conn.(interface{ Unwrap() net.Conn })
		if !ok {
			return nil
		}
		conn = inner.Unwrap()
	}
	return nil
}

// AddressShare counts held connections per source address and refuses one address more than
// its share. Its map holds at most one entry per held connection, so it is bounded by the
// holder's own connection cap (the mux's MaxPending, a channel's or the Raft stream's
// MaxConns) and adds nothing per bucket.
type AddressShare struct {
	mu    sync.Mutex
	limit int
	held  map[string]int
}

// NewAddressShare holds at most limit connections for each source address.
func NewAddressShare(limit int) *AddressShare {
	return &AddressShare{limit: limit, held: make(map[string]int)}
}

// ShareKey is the source address an AddressShare counts a connection under: the remote host
// without its port, with an IPv6 address reduced to its /64 as the client port's ledger does.
func ShareKey(remote net.Addr) string { return ledgerKey(remoteHost(remote)) }

// Admit takes one place for address, or reports false when it already holds its share. The
// release it returns frees the place.
func (a *AddressShare) Admit(address string) (release func(), ok bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held[address] >= a.limit {
		return nil, false
	}
	a.held[address]++
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.held[address]--; a.held[address] <= 0 {
			delete(a.held, address)
		}
	}, true
}
