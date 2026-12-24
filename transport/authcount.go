package transport

import (
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Process-wide counters for failed handshakes and refused logins. They are plain atomics, as
// recoveredDriverFaults is: the server's metrics read them, since transport cannot import the
// registry. Each accepted connection pays at most one atomic add, on the failure path only.
var (
	driverHandshakeFailures   atomic.Uint64
	internodeHandshakeFailure atomic.Uint64
	authFailureCounts         [len(AuthFailureReasonNames)]atomic.Uint64
)

// AuthFailureReasonNames is the closed list of reasons a refused login is counted under. The
// metric label takes its values from here and never from an error text, an account or an
// address, so the series count cannot grow with traffic.
var AuthFailureReasonNames = [...]string{"bad_credentials", "unknown_account", "rate_limited", "malformed", "other"}

const (
	authReasonBadCredentials = iota
	authReasonUnknownAccount
	authReasonRateLimited
	authReasonMalformed
	authReasonOther
)

// HandshakeFailures reports how many connections failed their TLS handshake (on the internode
// port also those that sent no valid first bytes) since the process started, by port.
func HandshakeFailures() (driver, internode uint64) {
	return driverHandshakeFailures.Load(), internodeHandshakeFailure.Load()
}

// AuthFailures reports the refused logins since the process started, indexed like
// AuthFailureReasonNames.
func AuthFailures() [len(AuthFailureReasonNames)]uint64 {
	var counts [len(AuthFailureReasonNames)]uint64
	for i := range authFailureCounts {
		counts[i] = authFailureCounts[i].Load()
	}
	return counts
}

// authFailureIndex maps a wire reason to its place in AuthFailureReasonNames. An AUTH_FAIL with
// no reason (zero) counts as bad_credentials, as the ledger does; a reason this build does not
// know counts as "other". The wire does not tell an unknown account from a wrong
// password (a login answers both alike), so no code maps to unknown_account and it stays at 0; a
// code this build does not know counts as "other".
func authFailureIndex(reason AuthFailReason) int {
	switch reason {
	case 0, AuthFailCredentials:
		return authReasonBadCredentials
	case AuthFailRateLimited:
		return authReasonRateLimited
	case AuthFailExchange, AuthFailProtocolMismatch:
		return authReasonMalformed
	default:
		return authReasonOther
	}
}

// countAuthFailure counts one refused login under its reason.
func countAuthFailure(reason AuthFailReason) {
	authFailureCounts[authFailureIndex(reason)].Add(1)
}

// CountInternodeHandshakes wraps a TLS listener so a connection whose TLS handshake fails is
// counted once on the internode series. It hands out the same *tls.Conn, so nothing the caller
// sees or checks changes; the handshake result is shared, so the caller's own first read or
// write still gets the real error. The PeerMux does not count a failure this goroutine counts
// (see countInternodeFailure), and a connection the mux closes itself before the handshake ends
// (shedding a healthy peer) is not a failure (see markShed). Cost: one goroutine and two map
// entries per accepted connection, both gone when the handshake finishes or the connection
// closes, and at most one atomic add per failure.
func CountInternodeHandshakes(ln net.Listener) net.Listener {
	return &countingListener{Listener: ln, pending: make(map[*tls.Conn]struct{})}
}

// shedConns holds, for each connection whose handshake is being counted, whether the local side
// closed it on purpose.
var shedConns sync.Map

type countingListener struct {
	net.Listener
	mu      sync.Mutex
	pending map[*tls.Conn]struct{} // connections whose handshake goroutine is still running
}

// Close stops accepting and wakes every handshake goroutine still waiting on a silent peer, so
// none outlives the listener. The woken handshakes are marked shed: the node ended them, the
// peer did not fail them. A read deadline in the past is enough; the connection itself stays
// open for whoever holds it.
func (l *countingListener) Close() error {
	err := l.Listener.Close()
	l.mu.Lock()
	for secured := range l.pending {
		if flag, ok := shedConns.Load(secured); ok {
			flag.(*atomic.Bool).Store(true) //nolint:forcetypeassert // only Accept stores here, always *atomic.Bool
		}
		_ = secured.SetReadDeadline(time.Now())
	}
	l.mu.Unlock()
	return err //nolint:wrapcheck // the listener's own error, passed through unchanged
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err //nolint:wrapcheck // the listener's own error, passed through unchanged
	}
	if secured, ok := conn.(*tls.Conn); ok {
		var shed atomic.Bool
		shedConns.Store(secured, &shed)
		l.mu.Lock()
		l.pending[secured] = struct{}{}
		l.mu.Unlock()
		go func() {
			defer func() {
				shedConns.Delete(secured)
				l.mu.Lock()
				delete(l.pending, secured)
				l.mu.Unlock()
			}()
			if secured.Handshake() != nil && !shed.Load() {
				internodeHandshakeFailure.Add(1)
			}
		}()
	}
	return conn, nil
}

// markShed records that the mux closes conn itself, so the handshake it interrupts is not
// counted as the peer's failure.
func markShed(conn net.Conn) {
	if shed, ok := shedConns.Load(conn); ok {
		shed.(*atomic.Bool).Store(true) //nolint:forcetypeassert // only Accept stores here, always *atomic.Bool
	}
}

// countInternodeFailure counts a connection whose first read failed or named no channel. A TLS
// connection whose handshake failed is already counted by the listener's goroutine, so it is
// skipped here; Handshake returns the stored result and blocks only until a running handshake
// ends, which the read deadline bounds.
func countInternodeFailure(conn net.Conn) {
	if secured, ok := conn.(*tls.Conn); ok && secured.Handshake() != nil {
		return
	}
	internodeHandshakeFailure.Add(1)
}
