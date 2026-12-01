package transport

import (
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
)

const (
	// KindVoteSignRequest is VOTE_SIGN_REQUEST: [position:8]. The asker is the handshake's node id,
	// and the entry to sign is the one that records the asker's own vote at that ledger position
	// (cluster.Raft.SignVoteFor). Nothing in the body names whose vote it is.
	KindVoteSignRequest byte = 0x2D
	// KindVoteSignReply is VOTE_SIGN_REPLY: [ok:1] then, on ok, [signature:64]; otherwise
	// [len:2][message], the signer's refusal.
	KindVoteSignReply byte = 0x2E
	// VoteSignatureLen is an ed25519 signature's length.
	VoteSignatureLen = 64
)

// VoteSignRequest asks a committed voter to sign the ledger entry that records the asker's own vote
// at ledger position Position (owner ruling 2026-11-24: no node signs its own vote).
type VoteSignRequest struct {
	Position uint64
}

// VoteSignReply is the voter's signature on Ok, or its refusal in Message.
type VoteSignReply struct {
	Ok        bool
	Signature [VoteSignatureLen]byte
	Message   string
}

func (VoteSignRequest) controlKind() byte { return KindVoteSignRequest }
func (VoteSignReply) controlKind() byte   { return KindVoteSignReply }

func (m VoteSignRequest) appendBody(dst []byte) ([]byte, error) {
	return binary.BigEndian.AppendUint64(dst, m.Position), nil
}

func (m VoteSignReply) appendBody(dst []byte) ([]byte, error) {
	if m.Ok {
		return append(append(dst, 1), m.Signature[:]...), nil
	}
	if len(m.Message) == 0 || len(m.Message) > math.MaxUint16 || !utf8.ValidString(m.Message) {
		return nil, fmt.Errorf("%w: VOTE_SIGN_REPLY refusal text is %d bytes and it is 1 to %d bytes of UTF-8", ErrControlBody, len(m.Message), math.MaxUint16)
	}
	dst = binary.BigEndian.AppendUint16(append(dst, 0), uint16(len(m.Message)))
	return append(dst, m.Message...), nil
}

func decodeVoteSignRequest(body []byte) (VoteSignRequest, error) {
	if err := controlBodyLength(KindVoteSignRequest, body, 8); err != nil {
		return VoteSignRequest{}, err
	}
	return VoteSignRequest{Position: binary.BigEndian.Uint64(body)}, nil
}

func decodeVoteSignReply(body []byte) (VoteSignReply, error) {
	if len(body) < 1 {
		return VoteSignReply{}, fmt.Errorf("%w: VOTE_SIGN_REPLY is empty", ErrControlBody)
	}
	switch body[0] {
	case 1:
		if err := controlBodyLength(KindVoteSignReply, body, 1+VoteSignatureLen); err != nil {
			return VoteSignReply{}, err
		}
		m := VoteSignReply{Ok: true}
		copy(m.Signature[:], body[1:])
		return m, nil
	case 0:
		if len(body) < 3 {
			return VoteSignReply{}, fmt.Errorf("%w: VOTE_SIGN_REPLY refusal has no text length", ErrControlBody)
		}
		if err := controlBodyLength(KindVoteSignReply, body, 3+int(binary.BigEndian.Uint16(body[1:]))); err != nil {
			return VoteSignReply{}, err
		}
		m := VoteSignReply{Message: string(body[3:])}
		if _, err := m.appendBody(nil); err != nil {
			return VoteSignReply{}, err
		}
		return m, nil
	}
	return VoteSignReply{}, fmt.Errorf("%w: VOTE_SIGN_REPLY status is %d, and it is 0 (refused) or 1 (signed)", ErrControlBody, body[0])
}
