package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// The handshake is the 60-byte HDPX header followed by the sender's node id.
// Every field is big-endian:
//
//	[0:4]   "HDPX"        [4] major     [5] channel     [6] min level   [7] writes level
//	[8:24]  cluster_id    [24:32] epoch [32:40] state_seq
//	[40:48] sent_at_ns    [48:50] nodeIDLen
//	[50:58] incarnation   [58] max level  [59] reserved (0)    [60:] node id
//
// Bytes 6, 7 and 58 are the sender's state-level range (Handshake.Min, Writes and Max),
// which lets builds of different levels agree on what each may write. They were the
// flags and reserved bytes, which no build ever set, so a build from before the range
// refuses a non-zero one. Level 0 in all three means a
// sender that declares no range. Byte 59 is the one byte left, zero.
const (
	// HandshakeBytes is the fixed part of the handshake; the node id follows.
	HandshakeBytes = 60
	handshakeMagic = "HDPX"
	// maxHandshakeNodeID bounds the node id so a hostile peer cannot make a
	// listener read an arbitrary length before it has authenticated.
	maxHandshakeNodeID = 255
)

// The five channels. These values are this build's and ride in byte 5.
const (
	HandshakeChannelData    byte = 1
	HandshakeChannelControl byte = 2
	HandshakeChannelSeed    byte = 3
	HandshakeChannelRaft    byte = 4
	// HandshakeChannelIdentity carries the one question a leader asks a node it is about
	// to add: who are you.
	HandshakeChannelIdentity byte = 5
)

// ErrStaleIncarnation is the refusal at the handshake: the peer is a stopped
// process speaking for an identity that has since been replaced.
var ErrStaleIncarnation = errors.New("stale incarnation")

// Handshake is the decoded header of a node-to-node connection.
type Handshake struct {
	Channel     byte
	ClusterID   [16]byte
	Epoch       uint64
	StateSeq    uint64
	SentAtNs    int64
	Incarnation uint64
	NodeID      string
	// Min, Max and Writes are the sender's state-level range: the lowest level it acts at, the
	// highest it can apply, and the level it emits now. All zero declares no range (an identity
	// dial, or a build from before the check). transport cannot import cluster, so the callers
	// that know the build's range set them.
	Min, Max, Writes uint8
	// PeerFingerprint is the SHA256 fingerprint of the ed25519 certificate the peer
	// authenticated its TLS connection with, filled in by the server side after the
	// handshake is read; it is never on the wire. Empty when the connection is not TLS.
	PeerFingerprint string
}

func handshakeRefusal(format string, args ...any) error {
	return fmt.Errorf("handshake refused: "+format, args...)
}

// validStateRange is nil for a range that is all zeros (none declared) or 1 <= min <= writes <= max.
// Encode and DecodeHandshake both apply it: a malformed range admitted on either side would let a
// lie about the range pass the overlap check.
func validStateRange(low, writes, high uint8) error {
	if low|high|writes == 0 || (low >= 1 && low <= writes && writes <= high) {
		return nil
	}
	return handshakeRefusal("the state range min %d, max %d, writes %d is malformed: it is all zeros or 1 <= min <= writes <= max", low, high, writes)
}

// Encode writes the header and node id. It refuses an unknown channel, a node id that is empty or
// longer than 255 bytes, and a malformed state range.
func (h Handshake) Encode() ([]byte, error) {
	if h.Channel < HandshakeChannelData || h.Channel > HandshakeChannelIdentity {
		return nil, handshakeRefusal("channel %d is not one of 1 data, 2 control, 3 seed, 4 raft, 5 identity", h.Channel)
	}
	if len(h.NodeID) == 0 || len(h.NodeID) > maxHandshakeNodeID {
		return nil, handshakeRefusal("node id is %d bytes: it must be 1 to %d", len(h.NodeID), maxHandshakeNodeID)
	}
	if err := validStateRange(h.Min, h.Writes, h.Max); err != nil {
		return nil, err
	}
	raw := make([]byte, HandshakeBytes, HandshakeBytes+len(h.NodeID))
	copy(raw, handshakeMagic)
	raw[4], raw[5] = ProtocolMajor, h.Channel
	raw[6], raw[7], raw[58] = h.Min, h.Writes, h.Max
	copy(raw[8:24], h.ClusterID[:])
	binary.BigEndian.PutUint64(raw[24:], h.Epoch)
	binary.BigEndian.PutUint64(raw[32:], h.StateSeq)
	binary.BigEndian.PutUint64(raw[40:], uint64(h.SentAtNs))
	binary.BigEndian.PutUint16(raw[48:], uint16(len(h.NodeID)))
	binary.BigEndian.PutUint64(raw[50:], h.Incarnation)
	return append(raw, h.NodeID...), nil
}

// DecodeHandshake reads exactly the bytes Encode writes and refuses anything
// else, including a set reserved byte (a future field must not be silently
// ignored). It never panics, and what it accepts encodes back to the same
// bytes.
func DecodeHandshake(raw []byte) (Handshake, error) {
	if len(raw) < HandshakeBytes {
		return Handshake{}, handshakeRefusal("%d bytes is shorter than the %d-byte header", len(raw), HandshakeBytes)
	}
	if string(raw[:4]) != handshakeMagic {
		return Handshake{}, handshakeRefusal("it does not start with %q, so the peer is not a hoardDB node", handshakeMagic)
	}
	if raw[4] != ProtocolMajor {
		return Handshake{}, handshakeRefusal("peer speaks major version %d, this node speaks %d", raw[4], ProtocolMajor)
	}
	if raw[59] != 0 {
		return Handshake{}, handshakeRefusal("the reserved byte is set: this build defines none")
	}
	if err := validStateRange(raw[6], raw[7], raw[58]); err != nil {
		return Handshake{}, err
	}
	idLen := int(binary.BigEndian.Uint16(raw[48:]))
	if len(raw) != HandshakeBytes+idLen {
		return Handshake{}, handshakeRefusal("header announces a %d-byte node id but %d bytes follow it", idLen, len(raw)-HandshakeBytes)
	}
	h := Handshake{
		Channel:     raw[5],
		Epoch:       binary.BigEndian.Uint64(raw[24:]),
		StateSeq:    binary.BigEndian.Uint64(raw[32:]),
		SentAtNs:    int64(binary.BigEndian.Uint64(raw[40:])),
		Incarnation: binary.BigEndian.Uint64(raw[50:]),
		NodeID:      string(raw[HandshakeBytes:]),
		Min:         raw[6], Writes: raw[7], Max: raw[58],
	}
	copy(h.ClusterID[:], raw[8:24])
	if _, err := h.Encode(); err != nil {
		return Handshake{}, err
	}
	return h, nil
}

// ReadHandshake reads one handshake from r: the fixed header, then the node
// id it announces.
func ReadHandshake(r io.Reader) (Handshake, error) {
	raw := make([]byte, HandshakeBytes, HandshakeBytes+maxHandshakeNodeID)
	if _, err := io.ReadFull(r, raw); err != nil {
		return Handshake{}, fmt.Errorf("read handshake header: %w", err)
	}
	idLen := int(binary.BigEndian.Uint16(raw[48:]))
	if idLen > maxHandshakeNodeID {
		return Handshake{}, handshakeRefusal("header announces a %d-byte node id; the limit is %d", idLen, maxHandshakeNodeID)
	}
	raw = raw[:HandshakeBytes+idLen]
	if _, err := io.ReadFull(r, raw[HandshakeBytes:]); err != nil {
		return Handshake{}, fmt.Errorf("read handshake node id: %w", err)
	}
	return DecodeHandshake(raw)
}

// CheckIncarnation refuses a peer whose incarnation is older than the one the
// cluster committed for its id: it is a stopped process speaking for a
// replaced identity. An equal or newer one is accepted, because a replacement
// can connect before this node has applied the commit that names it.
func (h Handshake) CheckIncarnation(committed uint64) error {
	if h.Incarnation < committed {
		return fmt.Errorf("%w: refused %s connection from %s: its incarnation %d is older than the committed %d, so it is a stopped process speaking for a replaced identity",
			ErrStaleIncarnation, channelWord(h.Channel), h.NodeID, h.Incarnation, committed)
	}
	return nil
}

func channelWord(channel byte) string {
	switch channel {
	case HandshakeChannelData:
		return "data"
	case HandshakeChannelControl:
		return "control"
	case HandshakeChannelSeed:
		return "seed"
	case HandshakeChannelRaft:
		return "raft"
	case HandshakeChannelIdentity:
		return "identity"
	}
	return "unknown"
}
