package ringclient

import (
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ErrNotFound is returned (wrapped, so test it with errors.Is) when a single-value read
// finds nothing: a Get of a missing document, a Pop of an empty store, a Take of an absent
// key. List-shaped reads (Peek, StoreList, List) answer an empty result instead.
var ErrNotFound = errors.New("ringclient: not found")

// Error is a refusal of a request: the ring code and the message, which names the fix. A
// request the shared codec refuses before anything is sent arrives as the same *Error, carrying
// the text the server would have sent for it, so a caller handles one type; in that case nothing
// reached the server. Detail is set for the codes that define one (NOT_OWNER, STALE_EPOCH,
// OWNER_DOWN, NO_QUORUM, LEASE_LAPSED, RF_UNSUPPORTED, and NOT_FOUND of an expired document).
type Error struct {
	// Code is the ring code of the protocol's Errors table.
	Code cluster.Code
	// Message is the text of the refusal, whether it came from a node or from the shared codec.
	Message string
	// Detail is the structured detail of the code, or nil.
	Detail *cluster.Detail
}

// Error returns the code and message.
func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

// Is makes errors.Is(err, ErrNotFound) true for the server's NOT_FOUND.
func (e *Error) Is(target error) bool { return target == ErrNotFound && e.Code == cluster.CodeNotFound }

// ErrOverloaded is returned (wrapped, so test it with errors.Is) when the server refused a
// connection because one of its limits is full: the per-source-address cap
// (HOARDDB_TCP_MAX_CONNS_PER_IP), the client budget (HOARDDB_MAX_CONNS) or, on the internode
// port, the peer budget (HOARDDB_MAX_PEER_CONNS) and its unauthenticated share. The error
// carries the server's text, which names the limit, the count and the setting that raises it.
var ErrOverloaded = errors.New("ringclient: the server is at a connection limit")

// TransportError is a refusal the server sent in the transport's shape rather than a ring
// error: an OpError whose payload is the {code, message} document of
// transport.WriteErrorResponse. The transport writes it before the ring layer has a say — a
// connection limit full at accept, a frame it refuses itself — so its code is the transport's,
// not a cluster.Code.
type TransportError struct {
	// Code is the transport's code; OVERLOADED for the connection limits.
	Code transport.ErrorCode
	// Message is the server's text verbatim: it names the limit, the count and the setting.
	Message string
}

// Error returns the code, the server's text and, for a connection limit, what to change.
func (e *TransportError) Error() string {
	if e.Code == transport.ErrOverloaded {
		return fmt.Sprintf("%s: %s. %s", e.Code, e.Message, overloadFix)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Is makes errors.Is(err, ErrOverloaded) true for the server's OVERLOADED.
func (e *TransportError) Is(target error) bool {
	return target == ErrOverloaded && e.Code == transport.ErrOverloaded
}

// overloadFix is what a caller of this package can do about a connection limit; the setting
// that raises the limit is the one the server's message names, and it differs by limit.
const overloadFix = "Share one Client across goroutines, which multiplexes its requests over one connection, " +
	"or close the clients you are done with; if you need more connections than the limit allows, " +
	"raise the setting the server's message names"

// refusalError decodes the payload of an OpError frame, ring or transport shape: the ring
// layer's {code, message, detail?} or the transport's {code, message}. Both carry the server's
// own text, so neither is thrown away.
func refusalError(payload []byte) error {
	if refusal, err := wire.DecodeRingError(payload); err == nil {
		return &Error{Code: refusal.Code, Message: refusal.Message, Detail: refusal.Detail}
	}
	if refusal, ok := transportRefusal(payload); ok {
		return refusal
	}
	return fmt.Errorf("the server refused the request with an error frame of %d bytes that is neither a ring error nor a transport refusal: %s",
		len(payload), printablePrefix(payload))
}

// transportRefusal reads the transport's error frame, {code: uint8, message: string}. It
// reports false for anything else, so a frame in neither shape keeps its diagnosable report.
func transportRefusal(payload []byte) (*TransportError, bool) {
	var refusal struct {
		Code    int32  `bson:"code"`
		Message string `bson:"message"`
	}
	if bson.Unmarshal(payload, &refusal) != nil || refusal.Message == "" || refusal.Code < 0 || refusal.Code > 0xFF {
		return nil, false
	}
	return &TransportError{Code: transport.ErrorCode(refusal.Code), Message: refusal.Message}, true
}

// printablePrefix is the first 120 bytes of a payload with every byte outside printable ASCII
// replaced by a dot: a refusal in neither shape is a protocol mismatch, and the report must
// carry what arrived.
func printablePrefix(payload []byte) string {
	const preview = 120
	if len(payload) > preview {
		payload = payload[:preview]
	}
	printable := make([]byte, len(payload))
	for i, b := range payload {
		if b < 0x20 || b > 0x7e {
			b = '.'
		}
		printable[i] = b
	}
	return string(printable)
}

// frameError names an unexpected opcode.
func frameError(op transport.Opcode, what string) error {
	return fmt.Errorf("%s was answered with opcode %s, want RING_REPLY", what, op)
}

// IsExpired reports whether err is the NOT_FOUND of a document that exists but is past its expire
// time. It reads the structured detail, never the message. An expired miss is also ErrNotFound.
func IsExpired(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound && refusal.Detail != nil && refusal.Detail.Expired
}

// ExpiresIn is the client's clock plus d, for filling the datetime field a bucket expires its documents at
// (`expire at <Field>`). The server never computes it: the expiry instant is the developer's.
func ExpiresIn(d time.Duration) time.Time { return time.Now().Add(d) }
