package wire

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1043BadEncID is the encoding clients that do not check UTF-8 sent for the id
// "\xff\xfe": a 0x50 string tag, the two bytes, then the component terminator.
func bug1043BadEncID() []byte { return []byte{0x50, 0xff, 0xfe, 0x00, 0x00} }

func bug1043BadIDValue() []byte { return stringValue("\xff\xfe") }

// bug1043Prologue is a client prologue that carries nothing; the requests below are
// read before the prologue's epoch or deadline matters.
func bug1043Prologue() []byte { return make([]byte, RingPrologueLen) }

// bug1043InsertBody hand-encodes an insert of the non-UTF-8 id, in conventions §9.1's
// form: class, 40-byte header, encID, the id value's length and value, then no fields.
// It is built by hand rather than by EncodeRingKeyed because the encoder is the thing
// under test: a test that used it would fail at the encoder, not at the server.
func bug1043InsertBody(env *u66Env) []byte {
	body := []byte{cluster.OpInsert}
	body = appendRingHeader(body, env.ref.entry.Decl.BucketID, env.ref.version, env.ref.entry.Seen)
	body = append(body, bug1043BadEncID()...)
	idValue := bug1043BadIDValue()
	body = binary.BigEndian.AppendUint32(body, uint32(len(idValue)))
	body = append(body, idValue...)
	return binary.BigEndian.AppendUint16(body, 0)
}

// bug1043GetBody hand-encodes a get of the same id.
func bug1043GetBody(env *u66Env) []byte {
	body := []byte{RingClassGet}
	body = appendRingHeader(body, env.ref.entry.Decl.BucketID, env.ref.version, env.ref.entry.Seen)
	return append(body, bug1043BadEncID()...)
}

// bug1043Refusal asserts the request was refused as a non-UTF-8 string id and says how
// to fix it: the fix it names must be one a client can run, and a binary id is not
// storable (cluster/wire/ringserve.go:ringCheckDocument refuses a non-string _id_), so it
// must name text.
func bug1043Refusal(t *testing.T, frame *transport.Frame) {
	t.Helper()
	refusal := u66Refusal(t, frame, cluster.CodeInvalidArgument)
	for _, word := range []string{"UTF-8", "hex or base64"} {
		if !strings.Contains(refusal.Message, word) {
			t.Fatalf("refusal %q does not name %q", refusal.Message, word)
		}
	}
}

// TestBUG1043AKeyedWriteRefusesANonUTF8StringID is the bug: the server stored the
// document. The encoder refuses the id only where a client would have used it, so the
// bytes reach the server and the server decides.
func TestBUG1043AKeyedWriteRefusesANonUTF8StringID(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	payload := append(bug1043Prologue(), bug1043InsertBody(env)...)
	bug1043Refusal(t, c.send(transport.OpRingKeyed, u66ID(), payload))
}

// TestBUG1043ABatchRefusesANonUTF8StringID covers the same write in a RING_BATCH, which
// decodes its operations through the same client operation decoder.
func TestBUG1043ABatchRefusesANonUTF8StringID(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	payload := append(bug1043Prologue(), 0x01)
	payload = append(payload, bug1043InsertBody(env)...)
	bug1043Refusal(t, c.send(transport.OpRingBatch, u66ID(), payload))
}

// TestBUG1043AGetManyRefusesANonUTF8StringID covers a read: the same bytes in a
// RING_GET_MANY key. Reads change nothing, but a driver that cannot encode the id
// cannot use the document the read would find either.
func TestBUG1043AGetManyRefusesANonUTF8StringID(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	body := bug1043GetBody(env)
	payload := append(bug1043Prologue(), 0x01)
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(body)))
	payload = append(payload, body...)
	bug1043Refusal(t, c.send(transport.OpRingGetMany, u66ID(), payload))
}

// TestBUG1043IDValidationAcceptsTextAZeroByteAndABinaryID is green before and after the
// fix: only a string-tagged id that is not valid UTF-8 is new. A zero byte is valid
// UTF-8 and stays escaped in the key, and a binary id is not a string at all, so the id
// rule leaves it to the document check (which refuses a non-string _id_ today).
func TestBUG1043IDValidationAcceptsTextAZeroByteAndABinaryID(t *testing.T) {
	env := u66Start(t)
	values := []struct {
		name   string
		encID  []byte
		idText string
	}{
		{"valid UTF-8", u66EncID(t, "ünï"), "ünï"},
		{"embedded zero", u66EncID(t, "a\x00b"), "a\x00b"},
		{"binary", mustEncodeID(t, []byte{0xff, 0xfe}), ""},
	}
	for _, value := range values {
		t.Run(value.name, func(t *testing.T) {
			body := []byte{RingClassGet}
			body = appendRingHeader(body, env.ref.entry.Decl.BucketID, env.ref.version, env.ref.entry.Seen)
			body = append(body, value.encID...)
			payload := append(bug1043Prologue(), body...)
			decoded, err := DecodeRingKeyed(payload)
			if err != nil {
				t.Fatalf("the id was refused: %v", err)
			}
			if string(decoded.Read.EncID) != string(value.encID) {
				t.Fatalf("the id decoded as %x, want %x", decoded.Read.EncID, value.encID)
			}
		})
	}
}

// TestBUG1043AValidTextIDAndAZeroByteStillWriteAndRead keeps the cases a document can
// actually be stored under: a valid UTF-8 string id, and one with an embedded zero.
func TestBUG1043AValidTextIDAndAZeroByteStillWriteAndRead(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	for _, id := range []string{"ünï", "a\x00b"} {
		u66Reply(t, c.keyed(env.doc(t, cluster.OpInsert, id, "Ada")))
		got := u66Reply(t, c.keyed(env.read(t, RingClassGet, id, "", 0)))
		if got.Found == nil || !*got.Found {
			t.Fatalf("the document %q was not read back after its insert", id)
		}
	}
}

func mustEncodeID(t *testing.T, id []byte) []byte {
	t.Helper()
	encoded, err := store.EncodeComponent(id)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
