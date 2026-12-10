package transport

import "encoding/binary"

// The read index of a login: a member asks the leader
// for the state_seq a read of the committed state must wait for. It has kinds of its own, apart
// from LEASE_REQ, because the two answers rest on different proofs: a lease grant needs only the
// leader's quorum round, so a new leader grants while its FSM is still behind; a read index also
// needs the leader's FSM to hold every entry committed before its term (the term's barrier), and
// only a read waits for that. Both kinds ride the control channel; the cluster version that
// brought them is state level 7, the first a rolling upgrade starts from, so this shape is frozen
// from v1.3 (entry-ring conventions §6.1).
const (
	// KindReadIndexReq is READ_INDEX_REQ: [nonce:8].
	KindReadIndexReq byte = 0x31
	// KindReadIndexReply is READ_INDEX_REPLY: [nonce:8][readIndex:8], readIndex the state_seq the
	// leader had applied once its term's barrier and a quorum round after the request succeeded.
	KindReadIndexReply byte = 0x32
)

// ReadIndexReq asks the leader for a read index.
type ReadIndexReq struct{ Nonce uint64 }

// ReadIndexReply is the leader's read index for the request with Nonce.
type ReadIndexReply struct {
	Nonce     uint64
	ReadIndex uint64
}

func (ReadIndexReq) controlKind() byte   { return KindReadIndexReq }
func (ReadIndexReply) controlKind() byte { return KindReadIndexReply }

func (m ReadIndexReq) appendBody(dst []byte) ([]byte, error) {
	return binary.BigEndian.AppendUint64(dst, m.Nonce), nil
}

func (m ReadIndexReply) appendBody(dst []byte) ([]byte, error) {
	dst = binary.BigEndian.AppendUint64(dst, m.Nonce)
	return binary.BigEndian.AppendUint64(dst, m.ReadIndex), nil
}

func decodeReadIndexReq(body []byte) (ReadIndexReq, error) {
	if err := controlBodyLength(KindReadIndexReq, body, 8); err != nil {
		return ReadIndexReq{}, err
	}
	return ReadIndexReq{Nonce: binary.BigEndian.Uint64(body)}, nil
}

func decodeReadIndexReply(body []byte) (ReadIndexReply, error) {
	if err := controlBodyLength(KindReadIndexReply, body, 16); err != nil {
		return ReadIndexReply{}, err
	}
	return ReadIndexReply{Nonce: binary.BigEndian.Uint64(body), ReadIndex: binary.BigEndian.Uint64(body[8:])}, nil
}
