package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// rewriteTestBucketID and rewriteTestName are the bucket the frames of these tests are about.
const (
	rewriteTestBucketID uint64 = 0x0102030405060708
	rewriteTestName            = "users"
)

// rewriteTestChange is an alter that uses every member of the change's wire form.
func rewriteTestChange() AlterChange {
	return AlterChange{
		Add:       []FieldEntry{{Name: "age", Type: "int"}, {Name: "joined", Type: "datetime"}},
		Drop:      []string{"nickname"},
		SetExpire: "joined",
	}
}

// rewriteTestRequest is the WriteRequest a drop or an alter of bucket rewriteTestName in database
// dbName sends for kind, built as dropb.go and alterb.go build it: the class, the key and the
// placeholder of the kind, and the slot the key places at.
func rewriteTestRequest(t *testing.T, kind RewriteKind, dbName string) WriteRequest {
	t.Helper()
	nameEnc, err := store.EncodeComponent(rewriteTestName)
	if err != nil {
		t.Fatal(err)
	}
	idEnc, err := store.EncodeComponent(idBytes(rewriteTestBucketID))
	if err != nil {
		t.Fatal(err)
	}
	op := cluster.Op{BucketID: store.BucketsBucketID, SchemaVersionSeen: 1, EncID: nameEnc, Fields: rewritePlaceholder(kind)}
	spec := RewriteSpec{Kind: kind, BucketID: rewriteTestBucketID, Name: rewriteTestName}
	switch kind {
	case RewriteDropMarker:
		op.Class = cluster.OpUpdate
	case RewriteDropReverseUpsert:
		op.Class, op.EncID, op.IDValue = cluster.OpUpsert, idEnc, bucketIDValue(rewriteTestBucketID)
	case RewriteDropSwept:
		op.Class = cluster.OpUpdate
		op.Fields[0].Value = append([]byte{0x05, 0, 4, 0, 0, 0}, make([]byte, store.SweptBytes)...)
	case RewriteDropDeclarationDelete:
		op.Class = cluster.OpDelete
	case RewriteDropReverseDelete:
		op.Class, op.EncID = cluster.OpDelete, idEnc
	case RewriteAlterPending:
		op.Class, spec.Change = cluster.OpUpdate, rewriteTestChange()
	}
	return WriteRequest{
		Slot: storage.SlotOf(storage.PlacementKey(dbName, systemBucketName, op.EncID)), DBID: 1, Op: op,
		Concern: machine.ConcernMajority, RequestID: [16]byte{0x11, 0x29, byte(kind)}, Hop: 1,
		Rewrite: func() ([]cluster.FieldOp, error) { return nil, nil }, RewriteSpec: &spec,
	}
}

var rewriteKinds = []RewriteKind{RewriteDropMarker, RewriteDropReverseUpsert, RewriteDropSwept, RewriteDropDeclarationDelete, RewriteDropReverseDelete, RewriteAlterPending}

// rewriteTrailerAt is where the rewrite trailer begins in a FORWARD_REWRITE body of req: right
// after the bytes EncodeForwardWriteBody gives the same request without its closure.
func rewriteTrailerAt(t *testing.T, req WriteRequest) int {
	t.Helper()
	req.Rewrite = nil
	plain, err := EncodeForwardWriteBody(req)
	if err != nil {
		t.Fatal(err)
	}
	return len(plain)
}

// TestForwardRewriteBodyRoundTripsEveryKind is T7's first half: each of the six steps crosses with
// its operation unchanged and its spec whole, the body opens with exactly FORWARD_WRITE's bytes,
// and neither the closure nor the two members that are not sent leave the sender.
func TestForwardRewriteBodyRoundTripsEveryKind(t *testing.T) {
	for _, kind := range rewriteKinds {
		req := rewriteTestRequest(t, kind, "app")
		req.ForwardBound = linkCallTimeout
		req.RewriteSpec.OnBuilt = func(uint64) {}
		body, err := EncodeForwardRewriteBody(req)
		if err != nil {
			t.Fatalf("kind %d: encoding: %v", kind, err)
		}
		plain := req
		plain.Rewrite = nil
		prefix, err := EncodeForwardWriteBody(plain)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(body, prefix) {
			t.Errorf("kind %d: the body does not open with EncodeForwardWriteBody's bytes", kind)
		}
		wantTrailer := 1 + 8 + 2 + len(rewriteTestName) + 4
		if kind != RewriteAlterPending && len(body) != len(prefix)+wantTrailer {
			t.Errorf("kind %d: the trailer is %d bytes, want %d (15 and the name)", kind, len(body)-len(prefix), wantTrailer)
		}
		got, err := DecodeForwardRewriteBody(body)
		if err != nil {
			t.Fatalf("kind %d: decoding: %v", kind, err)
		}
		if got.Rewrite != nil || got.ForwardBound != 0 || got.RewriteSpec == nil || got.RewriteSpec.OnBuilt != nil {
			t.Fatalf("kind %d: the decoded request carries a closure, a bound or no spec: %+v", kind, got)
		}
		want := *req.RewriteSpec
		want.OnBuilt = nil
		if !reflect.DeepEqual(*got.RewriteSpec, want) {
			t.Errorf("kind %d: spec %+v, want %+v", kind, *got.RewriteSpec, want)
		}
		if got.Hop != 1 || got.RequestID != req.RequestID || got.Concern != req.Concern {
			t.Errorf("kind %d: hop %d, request id %x, concern %d: not the request's", kind, got.Hop, got.RequestID, got.Concern)
		}
		again, err := cluster.EncodeClientOp(got.Op)
		if err != nil {
			t.Fatal(err)
		}
		sent, err := cluster.EncodeClientOp(req.Op)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(again, sent) {
			t.Errorf("kind %d: the operation changed on the way", kind)
		}
	}
}

// TestForwardRewriteEncoderRefusals: what the one encoder that takes a closure refuses, and that
// the plain encoder still refuses a closure.
func TestForwardRewriteEncoderRefusals(t *testing.T) {
	base := func() WriteRequest { return rewriteTestRequest(t, RewriteAlterPending, "app") }
	cases := map[string]func(*WriteRequest){
		"a claim sink":                   func(req *WriteRequest) { req.ClaimSink = func([][]byte) {} },
		"no spec":                        func(req *WriteRequest) { req.RewriteSpec = nil },
		"bucket id 0":                    func(req *WriteRequest) { req.RewriteSpec.BucketID = 0 },
		"an unknown kind":                func(req *WriteRequest) { req.RewriteSpec.Kind = 7 },
		"a type word over 255 bytes":     func(req *WriteRequest) { req.RewriteSpec.Change.Add[0].Type = strings.Repeat("t", 256) },
		"a change on a kind that is not": func(req *WriteRequest) { req.RewriteSpec.Kind = RewriteDropMarker },
		"an alter with no change":        func(req *WriteRequest) { req.RewriteSpec.Change = AlterChange{} },
	}
	for name, breakIt := range cases {
		req := base()
		breakIt(&req)
		if body, err := EncodeForwardRewriteBody(req); err == nil {
			t.Errorf("%s: encoded %d bytes, want a refusal", name, len(body))
		}
	}
	if _, err := EncodeForwardWriteBody(base()); err == nil {
		t.Error("EncodeForwardWriteBody took a request with a Rewrite; only the rewrite encoder may")
	}
}

// TestForwardRewriteBodyDecoderRefusals is T7's request table: every refusal the spec's section 4
// names for the request, each made by changing one thing in a body that decodes.
func TestForwardRewriteBodyDecoderRefusals(t *testing.T) {
	alter := rewriteTestRequest(t, RewriteAlterPending, "app")
	marker := rewriteTestRequest(t, RewriteDropMarker, "app")
	alterBody, err := EncodeForwardRewriteBody(alter)
	if err != nil {
		t.Fatal(err)
	}
	markerBody, err := EncodeForwardRewriteBody(marker)
	if err != nil {
		t.Fatal(err)
	}
	alterAt, markerAt := rewriteTrailerAt(t, alter), rewriteTrailerAt(t, marker)
	changeLenAt := func(at int) int { return at + 1 + 8 + 2 + len(rewriteTestName) }
	mutate := func(body []byte, edit func([]byte) []byte) []byte { return edit(bytes.Clone(body)) }
	cases := []struct {
		name string
		body []byte
		want string
	}{
		{"an unknown kind", mutate(markerBody, func(b []byte) []byte { b[markerAt] = 7; return b }), "kind"},
		{"kind 0", mutate(markerBody, func(b []byte) []byte { b[markerAt] = 0; return b }), "kind"},
		{"bucket id 0", mutate(markerBody, func(b []byte) []byte { clear(b[markerAt+1 : markerAt+9]); return b }), "bucket id 0"},
		{"a kind 6 with no change", mutate(alterBody, func(b []byte) []byte {
			b = b[:changeLenAt(alterAt)+4]
			clear(b[changeLenAt(alterAt):])
			return b
		}), "no change"},
		{"a change on another kind", mutate(alterBody, func(b []byte) []byte { b[alterAt] = byte(RewriteDropMarker); return b }), "change"},
		{"a dropExpire byte that is not 0 or 1", mutate(alterBody, func(b []byte) []byte { b[len(b)-1] = 2; return b }), "dropExpire"},
		{"trailing bytes", append(bytes.Clone(markerBody), 0), "after its last field"},
		{"trailing bytes inside the change", mutate(alterBody, func(b []byte) []byte {
			at := changeLenAt(alterAt)
			binary.BigEndian.PutUint32(b[at:], binary.BigEndian.Uint32(b[at:])+1)
			return append(b, 0)
		}), "after its last field"},
		{"a body cut short", alterBody[:len(alterBody)-3], ""},
	}
	for _, tc := range cases {
		got, err := DecodeForwardRewriteBody(tc.body)
		if err == nil {
			t.Errorf("%s: decoded as %+v, want a refusal", tc.name, got.RewriteSpec)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: refused with %q, want words about %q", tc.name, err, tc.want)
		}
	}
}

// TestForwardRewriteReplyRoundTrips is T7 for the reply: an answer with the version kind 6 built
// on, a refusal with each outcome word, and the two verdicts that stand for a closure's sentinel,
// which come back as the sentinel of the request's kind.
func TestForwardRewriteReplyRoundTrips(t *testing.T) {
	answer := WriteAnswer{Outcome: machine.OutcomeApplied, Pos: cluster.Position{Epoch: 3, Seq: 9}, CopiesConfirmed: 1}
	got, builtOn, err := DecodeForwardRewriteReply(EncodeForwardRewriteAnswer(answer, 41), RewriteAlterPending)
	if err != nil || builtOn != 41 || got.Pos != answer.Pos || got.Outcome != answer.Outcome {
		t.Fatalf("an alter's answer came back as %+v built on %d, %v; want %+v built on 41", got, builtOn, err, answer)
	}
	if _, builtOn, err = DecodeForwardRewriteReply(EncodeForwardRewriteAnswer(answer, 0), RewriteDropMarker); err != nil || builtOn != 0 {
		t.Fatalf("a marker's answer: built on %d, %v", builtOn, err)
	}
	refusal := &cluster.Error{Code: cluster.CodeBucketDropping, Message: "bucket users is dropping. Run 'x'"}
	for _, word := range []string{WriteNotApplied, WriteUnknown, WriteApplied} {
		_, _, err := DecodeForwardRewriteReply(EncodeForwardRewriteRefusal(refusal, word), RewriteAlterPending)
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != refusal.Code || coded.Message != refusal.Message {
			t.Fatalf("outcome %s: the refusal came back as %v, want the owner's code and words", word, err)
		}
		if tagged, found := outcomeOf(err); !found || tagged != word {
			t.Errorf("outcome %s: the decoded refusal is tagged %q (tagged %v)", word, tagged, found)
		}
	}
	sentinels := []struct {
		verdict byte
		kind    RewriteKind
		want    error
	}{
		{rewriteVerdictMoved, RewriteDropMarker, errDropMoved}, {rewriteVerdictMoved, RewriteDropDeclarationDelete, errDropMoved},
		{rewriteVerdictMoved, RewriteAlterPending, errAlterMoved},
		{rewriteVerdictGone, RewriteDropDeclarationDelete, errDropGone}, {rewriteVerdictGone, RewriteDropReverseDelete, errDropGone},
	}
	for _, tc := range sentinels {
		_, _, err := DecodeForwardRewriteReply(EncodeForwardRewriteVerdict(tc.verdict), tc.kind)
		if !errors.Is(err, tc.want) {
			t.Errorf("verdict %d for kind %d came back as %v, want %v", tc.verdict, tc.kind, err, tc.want)
		}
		if errors.Is(err, errAlterMoved) != (tc.kind == RewriteAlterPending) {
			t.Errorf("verdict %d for kind %d: errAlterMoved is the sentinel of kind 6 and of no other", tc.verdict, tc.kind)
		}
	}
}

// TestForwardRewriteReplyDecoderRefusals is T7's reply table: every refusal section 4 names.
func TestForwardRewriteReplyDecoderRefusals(t *testing.T) {
	answer := WriteAnswer{Outcome: machine.OutcomeApplied, Pos: cluster.Position{Epoch: 3, Seq: 9}}
	refusal := EncodeForwardRewriteRefusal(&cluster.Error{Code: cluster.CodeUnavailable, Message: "held"}, WriteNotApplied)
	badOutcome := bytes.Clone(refusal)
	badOutcome[1] = 3
	cases := []struct {
		name string
		body []byte
		kind RewriteKind
		want string
	}{
		{"an unknown verdict", []byte{4}, RewriteDropMarker, "verdict"},
		{"an unknown outcome byte", badOutcome, RewriteDropMarker, "outcome"},
		{"a built-on version for a kind that builds none", EncodeForwardRewriteAnswer(answer, 5), RewriteDropSwept, "builtOn"},
		{"verdict gone for kind 6", EncodeForwardRewriteVerdict(rewriteVerdictGone), RewriteAlterPending, "gone"},
		{"trailing bytes after moved", append(EncodeForwardRewriteVerdict(rewriteVerdictMoved), 0), RewriteDropMarker, "after its last field"},
		{"trailing bytes after gone", append(EncodeForwardRewriteVerdict(rewriteVerdictGone), 0), RewriteDropMarker, "after its last field"},
		{"trailing bytes after an answer", append(EncodeForwardRewriteAnswer(answer, 0), 0), RewriteDropMarker, "after its last field"},
		{"trailing bytes after a refusal", append(bytes.Clone(refusal), 0), RewriteDropMarker, "after its last field"},
		{"an answer under verdict refused", append([]byte{rewriteVerdictRefused, 0}, EncodeForwardWriteAnswer(answer)...), RewriteDropMarker, "refus"},
		{"a refusal under verdict answered", append(append([]byte{rewriteVerdictAnswered}, make([]byte, 8)...), EncodeForwardRefusal(&cluster.Error{Code: cluster.CodeUnavailable, Message: "x"})...), RewriteDropMarker, "answer"},
		{"an empty body", nil, RewriteDropMarker, ""},
	}
	for _, tc := range cases {
		got, builtOn, err := DecodeForwardRewriteReply(tc.body, tc.kind)
		if err == nil {
			t.Errorf("%s: decoded as %+v built on %d, want a refusal", tc.name, got, builtOn)
			continue
		}
		var coded *cluster.Error
		if errors.As(err, &coded) || errors.Is(err, errDropMoved) || errors.Is(err, errDropGone) || errors.Is(err, errAlterMoved) {
			t.Errorf("%s: came back as the owner's own answer %v, want a decoder refusal", tc.name, err)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: refused with %q, want words about %q", tc.name, err, tc.want)
		}
	}
}
