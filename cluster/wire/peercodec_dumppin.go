package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The ops of DUMP_PIN (online dump spec 4.3).
const (
	DumpPinOpen  byte = 1
	DumpPinTouch byte = 2
	DumpPinClose byte = 3
)

// dumpPinMaxUser is the longest session user DUMP_PIN carries: its length is one byte.
const dumpPinMaxUser = 255

// DumpPinRequest is one DUMP_PIN: open carries the session's user and its scoped database ids
// (sorted, no duplicates, at least one); touch and close carry neither. Epoch is e0 for an open and
// the sender's committed epoch otherwise.
type DumpPinRequest struct {
	Op    byte
	ID    [16]byte
	Epoch uint64
	User  string
	DBs   []uint64
}

// DumpPinState is what a member's answer says of the pin after the op (DUMP_PIN_REPLY's pin byte).
type DumpPinState byte

// The pin states of DUMP_PIN_REPLY.
const (
	// DumpPinNone is no pin: a close of an id the member did not hold.
	DumpPinNone DumpPinState = 0
	// DumpPinHeld is a pin the member holds after an open or a touch.
	DumpPinHeld DumpPinState = 1
	// DumpPinClosed is a pin this op ended: a close of a held pin, which dump_close counts.
	DumpPinClosed DumpPinState = 2
)

// DumpPinReply is a member's answer to DUMP_PIN: its remaining maximum age and idle drop and
// what the op left of the pin, or its refusal.
type DumpPinReply struct {
	Refusal   *cluster.Error
	ExpiresMs int64
	IdleMs    int32
	Pin       DumpPinState
}

// checkDumpPinShape refuses what neither side may send: an unknown op, a user over 255 bytes or not
// UTF-8, an open without databases or with unsorted or duplicate ids, and a touch or close that
// carries a user or databases.
func checkDumpPinShape(req DumpPinRequest) error {
	switch req.Op {
	case DumpPinOpen:
		if len(req.User) > dumpPinMaxUser || !utf8.ValidString(req.User) {
			return peerRefusal("DUMP_PIN user is %d bytes or not UTF-8; it must be UTF-8 of at most %d bytes", len(req.User), dumpPinMaxUser)
		}
		if len(req.DBs) == 0 || len(req.DBs) > 0xFFFF {
			return peerRefusal("DUMP_PIN open names %d databases; it must name 1 to 65535", len(req.DBs))
		}
		for i := 1; i < len(req.DBs); i++ {
			if req.DBs[i] <= req.DBs[i-1] {
				return peerRefusal("DUMP_PIN open names database %d after %d; the ids must be sorted with no duplicate", req.DBs[i], req.DBs[i-1])
			}
		}
	case DumpPinTouch, DumpPinClose:
		if len(req.User) != 0 || len(req.DBs) != 0 {
			return peerRefusal("DUMP_PIN %s carries a user of %d bytes and %d databases; it carries neither", dumpPinOpName(req.Op), len(req.User), len(req.DBs))
		}
	default:
		return peerRefusal("DUMP_PIN op %d is not 1 open, 2 touch or 3 close", req.Op)
	}
	return nil
}

func dumpPinOpName(op byte) string {
	if op == DumpPinTouch {
		return "touch"
	}
	return "close"
}

// EncodeDumpPin is a DUMP_PIN body: [op:1][id:16][epoch:8][userLen:1][user][dbCount:2][db:8]*.
func EncodeDumpPin(req DumpPinRequest) ([]byte, error) {
	if err := checkDumpPinShape(req); err != nil {
		return nil, err
	}
	body := make([]byte, 0, 1+16+8+1+len(req.User)+2+8*len(req.DBs))
	body = append(body, req.Op)
	body = append(body, req.ID[:]...)
	body = binary.BigEndian.AppendUint64(body, req.Epoch)
	body = append(body, byte(len(req.User)))
	body = append(body, req.User...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(req.DBs)))
	for _, db := range req.DBs {
		body = binary.BigEndian.AppendUint64(body, db)
	}
	return body, nil
}

// DecodeDumpPin reads a DUMP_PIN body strictly, in the style of DecodeForwardReadBody: every
// refusal names the field.
func DecodeDumpPin(body []byte) (DumpPinRequest, error) {
	r := &peerReader{rest: body, what: "DUMP_PIN"}
	var req DumpPinRequest
	var err error
	if req.Op, err = r.u8(); err != nil {
		return DumpPinRequest{}, err
	}
	if req.Op < DumpPinOpen || req.Op > DumpPinClose {
		return DumpPinRequest{}, peerRefusal("DUMP_PIN op %d is not 1 open, 2 touch or 3 close", req.Op)
	}
	id, err := r.take(16)
	if err != nil {
		return DumpPinRequest{}, err
	}
	copy(req.ID[:], id)
	if req.Epoch, err = r.u64(); err != nil {
		return DumpPinRequest{}, err
	}
	userLen, err := r.u8()
	if err != nil {
		return DumpPinRequest{}, err
	}
	user, err := r.take(int(userLen))
	if err != nil {
		return DumpPinRequest{}, err
	}
	req.User = string(user)
	count, err := r.u16()
	if err != nil {
		return DumpPinRequest{}, err
	}
	if count > 0 {
		req.DBs = make([]uint64, 0, min(int(count), len(r.rest)/8+1))
	}
	for range count {
		db, err := r.u64()
		if err != nil {
			return DumpPinRequest{}, err
		}
		req.DBs = append(req.DBs, db)
	}
	if err := r.done(); err != nil {
		return DumpPinRequest{}, err
	}
	if err := checkDumpPinShape(req); err != nil {
		return DumpPinRequest{}, err
	}
	return req, nil
}

// EncodeDumpPinReply is a DUMP_PIN_REPLY body: [0][expires_ms:8][idle_ms:4][pin:1], or the forward
// refusal form [1][code:2][len:4][msg].
func EncodeDumpPinReply(reply DumpPinReply) []byte {
	if reply.Refusal != nil {
		return EncodeForwardRefusal(reply.Refusal)
	}
	body := make([]byte, 0, 1+8+4+1)
	body = append(body, forwardAnswered)
	body = binary.BigEndian.AppendUint64(body, uint64(reply.ExpiresMs))
	body = binary.BigEndian.AppendUint32(body, uint32(reply.IdleMs))
	return append(body, byte(reply.Pin))
}

// DecodeDumpPinReply reads a DUMP_PIN_REPLY strictly. A refusal comes back in Refusal, not as the
// error, which is kept for a body that breaks the layout.
func DecodeDumpPinReply(body []byte) (DumpPinReply, error) {
	r := &peerReader{rest: body, what: "DUMP_PIN_REPLY"}
	status, err := r.u8()
	if err != nil {
		return DumpPinReply{}, err
	}
	switch status {
	case forwardAnswered:
	case forwardRefused:
		refusal := decodeForwardRefusal(r)
		var coded *cluster.Error
		if !errors.As(refusal, &coded) {
			return DumpPinReply{}, refusal
		}
		return DumpPinReply{Refusal: coded}, nil
	default:
		return DumpPinReply{}, peerRefusal("DUMP_PIN_REPLY status %d is not 0 answered or 1 refused", status)
	}
	expires, err := r.u64()
	if err != nil {
		return DumpPinReply{}, err
	}
	if expires > math.MaxInt64 {
		return DumpPinReply{}, peerRefusal("DUMP_PIN_REPLY expires_ms %d has its top bit set; it is at most %d", expires, int64(math.MaxInt64))
	}
	idle, err := r.u32()
	if err != nil {
		return DumpPinReply{}, err
	}
	if idle > math.MaxInt32 {
		return DumpPinReply{}, peerRefusal("DUMP_PIN_REPLY idle_ms %d has its top bit set; it is at most %d", idle, int32(math.MaxInt32))
	}
	pin, err := r.u8()
	if err != nil {
		return DumpPinReply{}, err
	}
	if DumpPinState(pin) > DumpPinClosed {
		return DumpPinReply{}, peerRefusal("DUMP_PIN_REPLY pin is %d; it is 0 none, 1 held or 2 closed", pin)
	}
	if err := r.done(); err != nil {
		return DumpPinReply{}, err
	}
	return DumpPinReply{ExpiresMs: int64(expires), IdleMs: int32(idle), Pin: DumpPinState(pin)}, nil
}

// dumpPinReplyOf is the reply to a DUMP_PIN op: the member's answer, or its refusal.
func dumpPinReplyOf(answer dumpPinAnswer, err error) (DumpPinReply, error) {
	if err == nil {
		reply := DumpPinReply{ExpiresMs: answer.ExpiresMs, IdleMs: answer.IdleMs}
		switch {
		case answer.Closed:
			reply.Pin = DumpPinClosed
		case answer.Held:
			reply.Pin = DumpPinHeld
		}
		return reply, nil
	}
	var coded *cluster.Error
	if errors.As(err, &coded) {
		return DumpPinReply{Refusal: coded}, nil
	}
	return DumpPinReply{}, fmt.Errorf("answering DUMP_PIN: %w", err)
}
