package wire

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// confirmDrop is a drop_bucket request that carries the name it drops as its confirmation.
func confirmDrop(confirm string) RingAdminRequest { return confirmDropOf("User", confirm) }

// confirmDropOf is confirmDrop for any bucket name.
func confirmDropOf(bucket, confirm string) RingAdminRequest {
	return RingAdminRequest{Cmd: AdminDropBucket, Database: "app", Bucket: bucket, Confirm: confirm}
}

// confirmRawDrop writes a drop_bucket document member by member, so a test can send what
// EncodeRingAdmin would refuse to write.
func confirmRawDrop(t *testing.T, members ...bson.E) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D(members))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func confirmMemberNames(t *testing.T, raw []byte) []string {
	t.Helper()
	elements, err := bson.Raw(raw).Elements()
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(elements))
	for i, element := range elements {
		names[i] = element.Key()
	}
	return names
}

func confirmRefusal(t *testing.T, err error) *cluster.Error {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument {
		t.Fatalf("error = %v, want INVALID_ARGUMENT", err)
	}
	return refusal
}

// TestADropBucketCarriesItsConfirmThroughTheCodec: the confirmation is the fourth member of a
// drop_bucket request, right after the name it repeats and ahead of expect_bucket_id, it
// survives a decode, and the decode re-encodes to the same bytes. The one mutation it must
// catch is a member written in any other place, or not written at all.
func TestADropBucketCarriesItsConfirmThroughTheCodec(t *testing.T) {
	for name, req := range map[string]RingAdminRequest{
		"confirm only":        confirmDrop("User"),
		"confirm and an id":   {Cmd: AdminDropBucket, Database: "app", Bucket: "User", Confirm: "User", ExpectBucketID: 0x1f4a2c9b7de30015},
		"a long bucket name":  {Cmd: AdminDropBucket, Database: "app", Bucket: strings.Repeat("b", ringMaxName), Confirm: strings.Repeat("b", ringMaxName)},
		"a multi-byte name":   {Cmd: AdminDropBucket, Database: "app", Bucket: "Schüler", Confirm: "Schüler"},
		"a name with a space": {Cmd: AdminDropBucket, Database: "app", Bucket: "My Users", Confirm: "My Users"},
	} {
		raw, err := EncodeRingAdmin(req)
		if err != nil {
			t.Errorf("%s: encode: %v", name, err)
			continue
		}
		want := []string{"cmd", "database", "bucket", "confirm"}
		if req.ExpectBucketID != 0 {
			want = append(want, "expect_bucket_id")
		}
		if got := confirmMemberNames(t, raw); !slices.Equal(got, want) {
			t.Errorf("%s: members = %v, want %v", name, got, want)
		}
		back, err := DecodeRingAdmin(raw)
		if err != nil || back.Confirm != req.Confirm || back.Bucket != req.Bucket || back.ExpectBucketID != req.ExpectBucketID {
			t.Errorf("%s: decode = %+v, %v", name, back, err)
			continue
		}
		if again, err := EncodeRingAdmin(back); err != nil || !bytes.Equal(again, raw) {
			t.Errorf("%s: the decoded request does not re-encode to the same bytes: %v", name, err)
		}
	}
}

// TestADropBucketWithoutItsConfirmIsRefused: an empty confirm and an absent one are the same
// refusal, INVALID_ARGUMENT, from the encoder and from the decoder. The text names the thing,
// says nothing was dropped and quotes the confirm to send.
func TestADropBucketWithoutItsConfirmIsRefused(t *testing.T) {
	_, encodeErr := EncodeRingAdmin(confirmDrop(""))
	absent := confirmRawDrop(t, bson.E{Key: "cmd", Value: AdminDropBucket}, bson.E{Key: "database", Value: "app"}, bson.E{Key: "bucket", Value: "User"})
	_, decodeErr := DecodeRingAdmin(absent)
	empty := confirmRawDrop(t, bson.E{Key: "cmd", Value: AdminDropBucket}, bson.E{Key: "database", Value: "app"}, bson.E{Key: "bucket", Value: "User"}, bson.E{Key: "confirm", Value: ""})
	_, emptyErr := DecodeRingAdmin(empty)
	for name, err := range map[string]error{"encode of an empty confirm": encodeErr, "decode of a document without it": decodeErr, "decode of an empty one": emptyErr} {
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		message := confirmRefusal(t, err).Message
		for _, want := range []string{"drop_bucket: confirm is missing", `send confirm "User"`, "Nothing was dropped"} {
			if !strings.Contains(message, want) {
				t.Errorf("%s: refusal %q lacks %q", name, message, want)
			}
		}
	}
}

// confirmEcho is how a refusal prints the confirm it received: ASCII-escaped, so two strings
// that look alike on a screen print differently, and cut to 64 bytes on a rune boundary with
// its full length after it, so a large confirm is not echoed back whole. The bucket is printed
// in full, escaped the same way, because it is a legal name of at most 1021 bytes and the fix
// quotes it.
func confirmEcho(confirm string) string {
	const echoed = 64
	if len(confirm) <= echoed {
		return strconv.QuoteToASCII(confirm)
	}
	cut := echoed
	for cut > 0 && !utf8.RuneStart(confirm[cut]) {
		cut--
	}
	return strconv.QuoteToASCII(confirm[:cut]) + "... (" + strconv.Itoa(len(confirm)) + " bytes)"
}

func confirmIsASCII(text string) bool {
	for i := 0; i < len(text); i++ {
		if text[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// TestADropBucketWhoseConfirmIsAnotherNameIsRefused: the comparison is byte for byte, so a
// typo, a case change, a space, a prefix, a canonically equivalent spelling (NFC against NFD,
// both ways), a compatibility spelling (fullwidth) and a NUL are each refused. The refusal prints
// both strings ASCII-escaped (so a pair that looks the same on screen reads differently), says
// "Nothing was dropped", quotes the confirm that would have worked, and echoes at most 64 bytes
// of the confirm. A confirm longer than any name is a mismatch, not a size error. The mutations:
// a trim, a case fold, a prefix match, a normalising comparison, a comparison cut at the first
// NUL, and a text that prints the raw strings.
func TestADropBucketWhoseConfirmIsAnotherNameIsRefused(t *testing.T) {
	const nfc, nfd = "Sch\u00fcler", "Schu\u0308ler"
	for _, pair := range []struct{ bucket, confirm string }{
		{"User", "Usr"}, {"User", "user"}, {"User", "USER"}, {"User", " User"}, {"User", "User "}, {"User", "Users"}, {"User", "Use"},
		{"User", "User\u0301"}, {"User", strings.Repeat("U", ringMaxName+1)},
		{"User", "User\x00"}, {"User", "\x00User"}, {"User", "Us\x00er"},
		{nfc, nfd}, {nfd, nfc}, {"User", "\uff35ser"},
	} {
		_, encodeErr := EncodeRingAdmin(confirmDropOf(pair.bucket, pair.confirm))
		raw := confirmRawDrop(t, bson.E{Key: "cmd", Value: AdminDropBucket}, bson.E{Key: "database", Value: "app"},
			bson.E{Key: "bucket", Value: pair.bucket}, bson.E{Key: "confirm", Value: pair.confirm})
		_, decodeErr := DecodeRingAdmin(raw)
		for where, err := range map[string]error{"encode": encodeErr, "decode": decodeErr} {
			if err == nil {
				t.Errorf("%s of bucket %+q confirm %+.20q: accepted", where, pair.bucket, pair.confirm)
				continue
			}
			message := confirmRefusal(t, err).Message
			bucket := strconv.QuoteToASCII(pair.bucket)
			for _, want := range []string{
				"drop_bucket: confirm is " + confirmEcho(pair.confirm) + " and the bucket is " + bucket,
				"send confirm " + bucket + " to drop it", "Nothing was dropped",
			} {
				if !strings.Contains(message, want) {
					t.Errorf("%s of bucket %+q confirm %+.20q: refusal %q lacks %q", where, pair.bucket, pair.confirm, message, want)
				}
			}
			if !confirmIsASCII(message) {
				t.Errorf("%s of bucket %+q confirm %+.20q: refusal %q holds a raw non-ASCII byte, so two look-alike names would print alike", where, pair.bucket, pair.confirm, message)
			}
			if len(message) > 400 {
				t.Errorf("%s of confirm %+.20q: refusal is %d bytes, the echo of the confirm is not cut", where, pair.confirm, len(message))
			}
		}
	}
}

// TestADropBucketCutsALongConfirmOnARuneBoundary: the echo of a confirm over 64 bytes stops
// before a multi-byte rune that straddles byte 64 rather than splitting it, so the echo stays
// legible as one escaped rune instead of falling back to escaped bytes. The expectation is
// written out here rather than copied from the echo, because a copy would move with the bug; the
// mutation is a cut at 64 with no walk back to a rune start.
func TestADropBucketCutsALongConfirmOnARuneBoundary(t *testing.T) {
	for _, straddle := range []struct {
		name, kept, partial string
	}{
		{"a two-byte rune laid over byte 64", strings.Repeat("U", 63), "\u00fc"},
		{"a three-byte rune laid over byte 64", strings.Repeat("U", 62), "\u20ac"},
		{"a four-byte rune laid over byte 64", strings.Repeat("U", 61), "\U0001f600"},
	} {
		confirm := straddle.kept + straddle.partial + strings.Repeat("x", 20)
		want := strconv.QuoteToASCII(straddle.kept) + "... (" + strconv.Itoa(len(confirm)) + " bytes)"
		raw := confirmRawDrop(t, bson.E{Key: "cmd", Value: AdminDropBucket}, bson.E{Key: "database", Value: "app"},
			bson.E{Key: "bucket", Value: "User"}, bson.E{Key: "confirm", Value: confirm})
		_, encodeErr := EncodeRingAdmin(confirmDropOf("User", confirm))
		_, decodeErr := DecodeRingAdmin(raw)
		for where, err := range map[string]error{"encode": encodeErr, "decode": decodeErr} {
			if err == nil {
				t.Errorf("%s: %s was accepted", where, straddle.name)
				continue
			}
			message := confirmRefusal(t, err).Message
			if !strings.Contains(message, "drop_bucket: confirm is "+want+" and the bucket is ") {
				t.Errorf("%s: %s: refusal %q does not echo %q", where, straddle.name, message, want)
			}
			if strings.Contains(message, `\x`) {
				t.Errorf("%s: %s: refusal %q holds a byte escape, so the echo cut a rune in half", where, straddle.name, message)
			}
			if !confirmIsASCII(message) {
				t.Errorf("%s: %s: refusal %q holds a raw non-ASCII byte", where, straddle.name, message)
			}
			if !strings.Contains(message, "Nothing was dropped") {
				t.Errorf("%s: %s: refusal %q does not say nothing was dropped", where, straddle.name, message)
			}
		}
	}
}

// TestOnlyDropBucketTakesAConfirm: every other command refuses the member, naming it, so a
// client cannot park a confirmation on a request that does not ask for one.
func TestOnlyDropBucketTakesAConfirm(t *testing.T) {
	for name, req := range map[string]RingAdminRequest{
		"describe_bucket":   {Cmd: AdminDescribeBucket, Database: "app", Bucket: "User", Confirm: "User"},
		"create_database":   {Cmd: AdminCreateDatabase, Name: "app", Confirm: "app"},
		"show_databases":    {Cmd: AdminShowDatabases, Confirm: "app"},
		"describe_database": {Cmd: AdminDescribeDatabase, Database: "app", Confirm: "app"},
	} {
		_, err := EncodeRingAdmin(req)
		if err == nil {
			t.Errorf("%s: a request with a confirm was accepted", name)
			continue
		}
		if message := confirmRefusal(t, err).Message; !strings.Contains(message, "confirm") {
			t.Errorf("%s: refusal %q does not name the member", name, message)
		}
	}
}

// TestTheConfirmIsCheckedBeforeAnyGrantIsAsked: the handler refuses a drop whose confirm is
// missing or another name before it asks the gate anything, so a session with no grant learns
// what its own request got wrong and nothing about the database; a drop with the right
// confirm is asked about, served, and answers dropping.
func TestTheConfirmIsCheckedBeforeAnyGrantIsAsked(t *testing.T) {
	node, _ := u30iFresh(t)
	ctx := context.Background()
	gate := &u42Recorder{}
	handler, err := NewRingHandler(node, u66AuthNext, gate)
	if err != nil {
		t.Fatal(err)
	}
	send := func(raw []byte) *transport.Frame {
		frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, u66ID(), raw))
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	members := func(confirm any) []byte {
		doc := []bson.E{{Key: "cmd", Value: AdminDropBucket}, {Key: "database", Value: "app"}, {Key: "bucket", Value: "User"}}
		if confirm != nil {
			doc = append(doc, bson.E{Key: "confirm", Value: confirm})
		}
		return confirmRawDrop(t, doc...)
	}
	for name, raw := range map[string][]byte{"missing": members(nil), "another name": members("Usr")} {
		refusal := u66Refusal(t, send(raw), cluster.CodeInvalidArgument)
		if !strings.Contains(refusal.Message, "Nothing was dropped") {
			t.Errorf("confirm %s: refusal %q does not say nothing was dropped", name, refusal.Message)
		}
	}
	if asks := gate.asks(); len(asks) != 0 {
		t.Fatalf("the gate was asked %+v before the confirm was checked", asks)
	}
	if reply := send(members("User")); reply.Opcode != transport.OpRingReply {
		t.Fatalf("a drop with its confirm answered %s %x", reply.Opcode, reply.Payload)
	}
	if len(gate.asks()) == 0 {
		t.Fatal("a drop with its confirm was never authorized")
	}
}

// TestOnlyTheHandlerDropsABucketOutsideTests: the in-process Node drop takes no confirm, so the
// rule holds only while the RING_ADMIN handler is its one production caller. A second caller (a
// sweep, a seed clean-up) would bypass the typed name silently; this fails when one appears, and
// the author either routes it through the confirm or records why it needs none.
func TestOnlyTheHandlerDropsABucketOutsideTests(t *testing.T) {
	allowed := map[string]bool{
		"cluster/wire/ringadmin_serve.go": true,
		"cluster/wire/node.go":            true,
		// The fault harness is test infrastructure no production package imports; its wide
		// schedule drops a bucket it created itself to audit that the drop frees it (BUG-1140).
		"cluster/harness/schedule_wide.go": true,
	}
	var callers []string
	err := filepath.WalkDir("../..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if entry.Name() == "testdata" || entry.Name() == "third_party" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(body, []byte(".StartDropBucket(")) || bytes.Contains(body, []byte(".StartDropBucketExpecting(")) {
			callers = append(callers, filepath.ToSlash(strings.TrimPrefix(path, "../../")))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, caller := range callers {
		if !allowed[caller] {
			t.Errorf("%s calls StartDropBucket or StartDropBucketExpecting, which take no confirm; route it through the typed name or record why it needs none", caller)
		}
	}
	if !slices.Contains(callers, "cluster/wire/ringadmin_serve.go") {
		t.Errorf("the handler is not among the callers %v, so this scan looked in the wrong place", callers)
	}
}
