package wire

import (
	"encoding/binary"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The verdict byte of FORWARD_REWRITE_REPLY. Moved and gone stand for the sentinel a step's guard
// returned at the owner; they carry nothing more.
const (
	rewriteVerdictAnswered byte = 0
	rewriteVerdictRefused  byte = 1
	rewriteVerdictMoved    byte = 2
	rewriteVerdictGone     byte = 3
)

// The outcome byte of a refused verdict, in this order on the wire: what the owner knows about the
// write, which is what a client that dialled the owner would be told.
var rewriteOutcomes = [...]string{WriteNotApplied, WriteUnknown, WriteApplied}

// EncodeForwardRewriteBody is the body of FORWARD_REWRITE: exactly EncodeForwardWriteBody's bytes
// for the request, then [kind:1][bucketID:8][nameLen:2][name][changeLen:4][change], the change
// present for RewriteAlterPending alone. It is the only encoder that takes a request with a
// Rewrite, and it sends the spec, never the closure: ForwardBound and OnBuilt stay behind.
func EncodeForwardRewriteBody(req WriteRequest) ([]byte, error) {
	if req.ClaimSink != nil {
		return nil, peerRefusal("a claim cannot be forwarded as a rewrite: its sink is a closure over the forwarder's memory")
	}
	spec := req.RewriteSpec
	if spec == nil {
		return nil, peerRefusal("a FORWARD_REWRITE needs the rewrite's spec, and this request has none")
	}
	if !spec.Kind.known() {
		return nil, peerRefusal("rewrite kind %d is not one of the six (1 to 6)", spec.Kind)
	}
	if spec.BucketID == 0 {
		return nil, peerRefusal("a FORWARD_REWRITE of kind %d names bucket id 0, which no bucket has", spec.Kind)
	}
	if len(spec.Name) > 1<<16-1 {
		return nil, peerRefusal("a bucket name of %d bytes does not fit a FORWARD_REWRITE", len(spec.Name))
	}
	var change []byte
	changed := len(spec.Change.Add) > 0 || len(spec.Change.Drop) > 0 || spec.Change.SetExpire != "" || spec.Change.DropExpire
	switch {
	case spec.Kind == RewriteAlterPending && !changed:
		return nil, peerRefusal("a FORWARD_REWRITE of an alter carries no change")
	case spec.Kind != RewriteAlterPending && changed:
		return nil, peerRefusal("a FORWARD_REWRITE of kind %d carries an alter's change, which only kind 6 has", spec.Kind)
	case changed:
		var err error
		if change, err = encodeAlterChange(spec.Change); err != nil {
			return nil, err
		}
	}
	plain := req
	plain.Rewrite = nil
	body, err := EncodeForwardWriteBody(plain)
	if err != nil {
		return nil, err
	}
	body = append(body, byte(spec.Kind))
	body = binary.BigEndian.AppendUint64(body, spec.BucketID)
	body = binary.BigEndian.AppendUint16(body, uint16(len(spec.Name)))
	body = append(body, spec.Name...)
	body = binary.BigEndian.AppendUint32(body, uint32(len(change)))
	return append(body, change...), nil
}

// encodeAlterChange is an AlterChange on the wire:
// [addCount:2]{[typeLen:1][type][nameLen:2][name]}*[dropCount:2]{[nameLen:2][name]}*[setExpireLen:2][setExpire][dropExpire:1].
// Only the name and the type of an added field are sent: the owner assigns the id.
func encodeAlterChange(change AlterChange) ([]byte, error) {
	if len(change.Add) > 1<<16-1 || len(change.Drop) > 1<<16-1 {
		return nil, peerRefusal("an alter that adds %d fields and drops %d does not fit a FORWARD_REWRITE", len(change.Add), len(change.Drop))
	}
	out := binary.BigEndian.AppendUint16(nil, uint16(len(change.Add)))
	for _, field := range change.Add {
		if len(field.Type) > 1<<8-1 {
			return nil, peerRefusal("the type word of added field %q is %d bytes, over the 255 a FORWARD_REWRITE carries", field.Name, len(field.Type))
		}
		if len(field.Name) > 1<<16-1 {
			return nil, peerRefusal("the name of an added field is %d bytes, over the 65535 a FORWARD_REWRITE carries", len(field.Name))
		}
		out = append(out, byte(len(field.Type)))
		out = append(out, field.Type...)
		out = binary.BigEndian.AppendUint16(out, uint16(len(field.Name)))
		out = append(out, field.Name...)
	}
	out = binary.BigEndian.AppendUint16(out, uint16(len(change.Drop)))
	for _, name := range change.Drop {
		if len(name) > 1<<16-1 {
			return nil, peerRefusal("the name of a dropped field is %d bytes, over the 65535 a FORWARD_REWRITE carries", len(name))
		}
		out = binary.BigEndian.AppendUint16(out, uint16(len(name)))
		out = append(out, name...)
	}
	if len(change.SetExpire) > 1<<16-1 {
		return nil, peerRefusal("the expiry field's name is %d bytes, over the 65535 a FORWARD_REWRITE carries", len(change.SetExpire))
	}
	out = binary.BigEndian.AppendUint16(out, uint16(len(change.SetExpire)))
	out = append(out, change.SetExpire...)
	dropExpire := byte(0)
	if change.DropExpire {
		dropExpire = 1
	}
	return append(out, dropExpire), nil
}

// text reads a length-prefixed string whose length is width bytes wide (1 or 2).
func (r *peerReader) text(width int) (string, error) {
	length := 0
	if width == 1 {
		short, err := r.u8()
		if err != nil {
			return "", err
		}
		length = int(short)
	} else {
		long, err := r.u16()
		if err != nil {
			return "", err
		}
		length = int(long)
	}
	raw, err := r.take(length)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func decodeAlterChange(body []byte) (AlterChange, error) {
	r := &peerReader{rest: body, what: "the change of a FORWARD_REWRITE"}
	var change AlterChange
	adds, err := r.u16()
	if err != nil {
		return AlterChange{}, err
	}
	for range adds {
		var field FieldEntry
		if field.Type, err = r.text(1); err != nil {
			return AlterChange{}, err
		}
		if field.Name, err = r.text(2); err != nil {
			return AlterChange{}, err
		}
		change.Add = append(change.Add, field)
	}
	drops, err := r.u16()
	if err != nil {
		return AlterChange{}, err
	}
	for range drops {
		name, err := r.text(2)
		if err != nil {
			return AlterChange{}, err
		}
		change.Drop = append(change.Drop, name)
	}
	if change.SetExpire, err = r.text(2); err != nil {
		return AlterChange{}, err
	}
	dropExpire, err := r.u8()
	if err != nil {
		return AlterChange{}, err
	}
	if dropExpire > 1 {
		return AlterChange{}, peerRefusal("the dropExpire byte of a FORWARD_REWRITE is %d, not 0 or 1", dropExpire)
	}
	change.DropExpire = dropExpire == 1
	return change, r.done()
}

// DecodeForwardRewriteBody reads a FORWARD_REWRITE body into a request that carries the spec and
// no closure; the caller fills Slot, DBID, FromNode and FrameEpoch from the envelope and builds
// the closure from the spec. What needs the owner's state (the placeholder, the key, the slot,
// the bitmap's length) is checked there, not here.
func DecodeForwardRewriteBody(body []byte) (WriteRequest, error) {
	r := &peerReader{rest: body, what: "FORWARD_REWRITE"}
	req, err := r.forwardWrite()
	if err != nil {
		return WriteRequest{}, err
	}
	kind, err := r.u8()
	if err != nil {
		return WriteRequest{}, err
	}
	spec := &RewriteSpec{Kind: RewriteKind(kind)}
	if !spec.Kind.known() {
		return WriteRequest{}, peerRefusal("FORWARD_REWRITE kind %d is not one of the six rewrite kinds (1 to 6)", kind)
	}
	if spec.BucketID, err = r.u64(); err != nil {
		return WriteRequest{}, err
	}
	if spec.BucketID == 0 {
		return WriteRequest{}, peerRefusal("FORWARD_REWRITE names bucket id 0, which no bucket has")
	}
	if spec.Name, err = r.text(2); err != nil {
		return WriteRequest{}, err
	}
	changeLen, err := r.u32()
	if err != nil {
		return WriteRequest{}, err
	}
	switch {
	case spec.Kind == RewriteAlterPending && changeLen == 0:
		return WriteRequest{}, peerRefusal("FORWARD_REWRITE of kind 6 (an alter's pending table) carries no change")
	case spec.Kind != RewriteAlterPending && changeLen != 0:
		return WriteRequest{}, peerRefusal("FORWARD_REWRITE of kind %d carries a change of %d bytes, which only kind 6 has", kind, changeLen)
	}
	raw, err := r.take(int(min(int64(changeLen), int64(len(r.rest))+1)))
	if err != nil {
		return WriteRequest{}, err
	}
	if changeLen > 0 {
		if spec.Change, err = decodeAlterChange(raw); err != nil {
			return WriteRequest{}, err
		}
	}
	req.RewriteSpec = spec
	return req, r.done()
}

// EncodeForwardRewriteAnswer is a FORWARD_REWRITE_REPLY that carries an answer: [0][builtOn:8]
// then EncodeForwardWriteAnswer's bytes. builtOn is the schema_version an alter's pending table
// was built on, and 0 for every other kind.
func EncodeForwardRewriteAnswer(answer WriteAnswer, builtOn uint64) []byte {
	body := binary.BigEndian.AppendUint64([]byte{rewriteVerdictAnswered}, builtOn)
	return append(body, EncodeForwardWriteAnswer(answer)...)
}

// EncodeForwardRewriteRefusal is a FORWARD_REWRITE_REPLY that carries the owner's refusal:
// [1][outcome:1] then EncodeForwardRefusal's bytes. outcome is one of the three write outcome
// words; any other word is sent as unknown, the word that claims least.
func EncodeForwardRewriteRefusal(refusal *cluster.Error, outcome string) []byte {
	word := byte(1)
	for at, known := range rewriteOutcomes {
		if known == outcome {
			word = byte(at)
		}
	}
	return append([]byte{rewriteVerdictRefused, word}, EncodeForwardRefusal(refusal)...)
}

// EncodeForwardRewriteVerdict is a FORWARD_REWRITE_REPLY that is a bare verdict: moved or gone.
func EncodeForwardRewriteVerdict(verdict byte) []byte { return []byte{verdict} }

// rewriteMoved is the sentinel a step of kind returns when its guard found the document changed.
func rewriteMoved(kind RewriteKind) error {
	if kind == RewriteAlterPending {
		return errAlterMoved
	}
	return errDropMoved
}

// DecodeForwardRewriteReply reads the owner's answer to a FORWARD_REWRITE of kind as the run that
// sent the step reads a local one: the answer and the version kind 6 built on; the owner's refusal
// as a *cluster.Error tagged with the outcome word the owner sent; or, for the verdicts moved and
// gone, the sentinel the step's own closure returns (errDropMoved, errDropGone, errAlterMoved).
// Anything else is a decoder refusal, which carries no code and no sentinel.
func DecodeForwardRewriteReply(body []byte, kind RewriteKind) (answer WriteAnswer, builtOn uint64, err error) {
	r := &peerReader{rest: body, what: "FORWARD_REWRITE_REPLY"}
	verdict, err := r.u8()
	if err != nil {
		return WriteAnswer{}, 0, err
	}
	switch verdict {
	case rewriteVerdictAnswered:
		if builtOn, err = r.u64(); err != nil {
			return WriteAnswer{}, 0, err
		}
		if builtOn != 0 && kind != RewriteAlterPending {
			return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY carries builtOn %d for kind %d, and only kind 6 builds on a version", builtOn, kind)
		}
		if len(r.rest) == 0 || r.rest[0] != forwardAnswered {
			return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY verdict answered is not followed by an answer")
		}
		answer, err = DecodeForwardWriteReply(r.rest)
		if err != nil {
			return WriteAnswer{}, 0, fmt.Errorf("FORWARD_REWRITE_REPLY: %w", err)
		}
		return answer, builtOn, nil
	case rewriteVerdictRefused:
		outcome, err := r.u8()
		if err != nil {
			return WriteAnswer{}, 0, err
		}
		if int(outcome) >= len(rewriteOutcomes) {
			return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY outcome byte %d is not 0 not_applied, 1 unknown or 2 applied", outcome)
		}
		status, err := r.u8()
		if err != nil {
			return WriteAnswer{}, 0, err
		}
		if status != forwardRefused {
			return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY verdict refused is not followed by a refusal")
		}
		refusal := decodeForwardRefusal(r)
		if _, coded := refusal.(*cluster.Error); !coded { //nolint:errorlint // decodeForwardRefusal returns the refusal itself or a decoder error, never a wrapped one
			return WriteAnswer{}, 0, refusal
		}
		return WriteAnswer{}, 0, &outcomeError{outcome: rewriteOutcomes[outcome], err: refusal}
	case rewriteVerdictMoved:
		if err := r.done(); err != nil {
			return WriteAnswer{}, 0, err
		}
		return WriteAnswer{}, 0, rewriteMoved(kind)
	case rewriteVerdictGone:
		if err := r.done(); err != nil {
			return WriteAnswer{}, 0, err
		}
		if kind == RewriteAlterPending {
			return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY verdict gone answers kind 6, and an alter's rewrite never says gone")
		}
		return WriteAnswer{}, 0, errDropGone
	}
	return WriteAnswer{}, 0, peerRefusal("FORWARD_REWRITE_REPLY verdict %d is not 0 answered, 1 refused, 2 moved or 3 gone", verdict)
}
