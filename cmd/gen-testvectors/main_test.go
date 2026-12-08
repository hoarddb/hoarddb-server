package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// The committed vectors live outside this module, in the repository's
// Apache-2.0 clients/ tree. The published server tree carries this module
// alone (scripts/publish-tree.sh), so there a missing file is expected; in the
// private repository, which has scripts/ci.sh beside the module, it is a
// failure.
const (
	committedVectorsPath = "../../../clients/testdata/driver-vectors/v1.json"
	privateTreeMarker    = "../../../scripts/ci.sh"
)

// committedVectors reads the committed file, failing when the private tree
// lacks it and skipping, by name, only in the published tree.
func committedVectors(t *testing.T) []byte {
	t.Helper()
	committed, err := os.ReadFile(committedVectorsPath)
	if err == nil {
		return committed
	}
	if errors.Is(err, fs.ErrNotExist) {
		if _, markerErr := os.Stat(privateTreeMarker); errors.Is(markerErr, fs.ErrNotExist) {
			t.Skipf("published server tree: clients/ is not part of it, so there is no committed %s to check", committedVectorsPath)
		}
	}
	t.Fatalf("reading the committed vectors %s: %v; generate them with 'make vectors' (hoardDB/Makefile)", committedVectorsPath, err)
	return nil
}

var (
	firstGeneration     []byte
	firstGenerationErr  error
	firstGenerationOnce sync.Once
)

// generatedOnce runs one full generation per test binary and shares it: a
// generation starts four servers and is the slow part of every test here.
func generatedOnce(t *testing.T) []byte {
	t.Helper()
	firstGenerationOnce.Do(func() {
		firstGeneration, firstGenerationErr = generateForTest(t)
	})
	if firstGenerationErr != nil {
		t.Fatalf("generating the vectors: %v", firstGenerationErr)
	}
	return firstGeneration
}

func generateForTest(t *testing.T) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	var progress bytes.Buffer
	generated, err := generateFile(ctx, generateOptions{log: &progress})
	if err != nil {
		t.Logf("generator log:\n%s", progress.String())
	}
	return generated, err
}

// TestDriverVectorsMatchServerProto is the drift guard: the
// committed vectors are what the server at this commit answers, so a request
// or response type that gains or loses a field without the vectors changing
// fails here, naming the vector and the field.
func TestDriverVectorsMatchServerProto(t *testing.T) {
	committed := committedVectors(t)
	differences, err := compareVectorFiles(committed, generatedOnce(t))
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	if len(differences) > 0 {
		t.Fatalf("the committed vectors do not match the server at this commit; regenerate with 'make vectors' and review the diff, because a payload change is a change to every driver:\n  %s",
			joinLines(differences))
	}
}

// TestGenerationIsDeterministic: two generations are byte-identical, so the
// committed file can be compared byte for byte and a diff in review is a
// change in the server, never noise.
func TestGenerationIsDeterministic(t *testing.T) {
	first := generatedOnce(t)
	second, err := generateForTest(t)
	if err != nil {
		t.Fatalf("second generation: %v", err)
	}
	if !bytes.Equal(first, second) {
		differences, err := compareVectorFiles(first, second)
		if err != nil {
			t.Fatalf("comparing: %v", err)
		}
		t.Fatalf("two generations differ (%d and %d bytes); a value that varies run to run is not normalised:\n  %s",
			len(first), len(second), joinLines(differences))
	}
}

// TestEveryServedClientOpcodeHasAVector: the opcodes a ring node serves to a
// driver (the handshake, the ring opcodes and the control probe) each have at
// least one exchange vector. Every other opcode the server names is the
// retired single-engine protocol, which has no vector (the generator refuses
// it: legacyOpcodeRefusal).
func TestEveryServedClientOpcodeHasAVector(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	exchanged := make(map[uint8]bool)
	for _, v := range file.Vectors {
		if v.Kind == "exchange" && v.Request != nil {
			exchanged[v.Request.Opcode] = true
		}
	}
	var missing []string
	for code := 0; code < 256; code++ {
		op := transport.Opcode(code)
		if op.String() == "UNKNOWN" || legacyOpcodeRefusal(op) != nil {
			continue
		}
		if !exchanged[uint8(op)] {
			missing = append(missing, op.String())
		}
	}
	if len(missing) > 0 {
		t.Errorf("served client opcodes with no exchange vector: %s; add a case to the ring cases or the handshake cases", strings.Join(missing, ", "))
	}
}

// TestAllowedFieldsAreTheRequestTypes: each request vector's allowed_fields
// is its request type's wire names minus the internal ones (handbook wire.md
// section 3), and the request it carries uses only those names, so a new
// request field cannot reach drivers unannounced.
func TestAllowedFieldsAreTheRequestTypes(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, v := range file.Vectors {
		if v.Kind != "exchange" {
			continue
		}
		requests := []*vectorRequest{v.Request}
		if v.Proof != nil {
			requests = append(requests, v.Proof.Request)
		}
		for _, request := range requests {
			// A request with payload_hex and no payload_json is raw bytes on
			// purpose: GET_FAST's compact form, or a payload that is not BSON.
			if request == nil || len(request.PayloadJSON) == 0 && request.PayloadHex != "" {
				continue
			}
			want, known := allowedFieldsFor(transport.Opcode(request.Opcode))
			if !known {
				t.Errorf("vector %q: no request type is mapped for %s", v.Name, request.OpcodeName)
				continue
			}
			if !slices.Equal(request.AllowedFields, want) {
				t.Errorf("vector %q: allowed_fields %v, the request type's wire names are %v", v.Name, request.AllowedFields, want)
			}
			sent, err := topLevelNames(request.PayloadHex)
			if err != nil {
				t.Errorf("vector %q: %v", v.Name, err)
				continue
			}
			// A refused field is one the vector sends on purpose to show the server
			// refusing it; it is never an allowed one.
			for _, name := range sent {
				if !slices.Contains(want, name) && !slices.Contains(request.RefusedFields, name) {
					t.Errorf("vector %q sends %q, which is not an allowed field", v.Name, name)
				}
			}
			for _, name := range request.RefusedFields {
				if slices.Contains(want, name) {
					t.Errorf("vector %q refuses %q, which is an allowed field", v.Name, name)
				}
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no request vectors were checked")
	}
}

// TestGeneratorRefusesTheURIVectors: an -out naming the hand-maintained URI
// vectors is refused and nothing is written.
func TestGeneratorRefusesTheURIVectors(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "clients", "testdata", "uri-vectors")
	var stdout, stderr bytes.Buffer
	err := run([]string{"-out", target}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "uri-vectors") {
		t.Fatalf("run -out %s returned %v; want a refusal naming uri-vectors", target, err)
	}
	written := 0
	walkErr := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path != root {
			written++
		}
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
	if written != 0 {
		t.Fatalf("the refused run created %d paths under %s; it must write nothing", written, root)
	}
}

// TestNormaliseSortsAndFixesDocumentsInsideItems: a peek answers its documents
// in an items array; each is a stored document whose field order the server
// does not keep and whose server-minted _id_ differs per run.
func TestNormaliseSortsAndFixesDocumentsInsideItems(t *testing.T) {
	answerWith := func(documentID string, idFirst bool) []byte {
		idElement := bsoncore.AppendStringElement(nil, "_id_", documentID)
		nameElement := bsoncore.AppendStringElement(nil, "Name", "Ada")
		members := append(slices.Clone(nameElement), idElement...)
		if idFirst {
			members = append(slices.Clone(idElement), nameElement...)
		}
		itemDocument := bsoncore.BuildDocument(nil, members)
		itemsArray := bsoncore.BuildArray(nil, bsoncore.Value{Type: bson.TypeEmbeddedDocument, Data: itemDocument})
		return bsoncore.BuildDocument(nil, bsoncore.AppendArrayElement(nil, "items", itemsArray))
	}
	rules := normaliseRules{varyPaths: []string{"items[]._id_"}}
	left, err := normaliseAnswer(answerWith("0199-aaaa", true), rules)
	if err != nil {
		t.Fatalf("normalising: %v", err)
	}
	right, err := normaliseAnswer(answerWith("0199-bbbb", false), rules)
	if err != nil {
		t.Fatalf("normalising: %v", err)
	}
	if !bytes.Equal(left.payload, right.payload) {
		t.Fatalf("items[] documents were not normalised: %v != %v", bsoncore.Document(left.payload), bsoncore.Document(right.payload))
	}
}

// TestPongIsWhatTheServerSends checks the PONG vector: the TCP serve
// path answers PING itself with an empty payload (transport/serve.go:ServeFrame),
// so the vector must say the PONG has no fields and must not claim {ok: true}.
func TestPongIsWhatTheServerSends(t *testing.T) {
	var written bytes.Buffer
	session := &transport.Session{RemoteAddr: "vectors-test"}
	ping := transport.NewFrameWithID(transport.OpPing, [16]byte{1}, nil)
	handler := func(context.Context, *transport.Frame) (*transport.Frame, error) {
		t.Error("PING reached the request handler")
		return nil, nil
	}
	if err := transport.ServeFrame(context.Background(), session, ping, &written, handler, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("serving PING: %v", err)
	}
	pong, err := transport.DecodeFrame(&written)
	if err != nil {
		t.Fatalf("reading the PONG: %v", err)
	}
	if len(pong.Payload) != 0 {
		t.Fatalf("the server's PONG carries %d payload bytes; this test's premise (an empty PONG) is gone", len(pong.Payload))
	}

	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range file.Vectors {
		if v.Name != "ping before authentication" {
			continue
		}
		if v.Response.PayloadHex != "" {
			t.Errorf("PONG payload_hex = %q, the server sends none", v.Response.PayloadHex)
		}
		if len(v.Response.Fields) != 0 {
			t.Errorf("PONG fields = %v, the server's PONG has no payload", v.Response.Fields)
		}
		if strings.Contains(v.Notes, "{ok") {
			t.Errorf("notes claim a PONG payload: %q", v.Notes)
		}
		return
	}
	t.Fatal("no \"ping before authentication\" vector")
}

// TestNotesDoNotPromiseUnlandedWork fails when a vector note still says its
// subject is waiting on a build step. A note that said "pending ... step 11"
// outlived the step it named (query pipelining landed) and told drivers the
// capabilities list was about to change shape. Only notes are checked: server
// messages quoted in responses legitimately contain "pending" (a metric name).
func TestNotesDoNotPromiseUnlandedWork(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range file.Vectors {
		loweredNotes := strings.ToLower(v.Notes)
		for _, stale := range []string{"pending", "step 11"} {
			if strings.Contains(loweredNotes, stale) {
				t.Errorf("vector %q: note mentions %q, a promise about unlanded work: %q", v.Name, stale, v.Notes)
			}
		}
	}
}

// TestCommittedVectorsCarryNoServerCommit: the corpus is public (it ships in the bson library) and the
// server's git history is private, so server_commit is the word "unknown".
func TestCommittedVectorsCarryNoServerCommit(t *testing.T) {
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	if file.ServerCommit != vectorsServerCommit {
		t.Fatalf("server_commit is %q; the committed corpus carries %q, never a private commit hash: regenerate with 'make vectors'", file.ServerCommit, vectorsServerCommit)
	}
}

// TestGeneratedVectorsCarryNoServerCommit: a generation inside a git checkout writes "unknown" too.
func TestGeneratedVectorsCarryNoServerCommit(t *testing.T) {
	file, err := decodeVectorFile(generatedOnce(t))
	if err != nil {
		t.Fatal(err)
	}
	if file.ServerCommit != vectorsServerCommit {
		t.Fatalf("a generation wrote server_commit %q; it writes %q", file.ServerCommit, vectorsServerCommit)
	}
}

// rowIdentity is what a driver that pins a published row sees of its bytes: the request id, the response id (a refusal
// row has only one of them) and the sha256 of the frame, each a dash when the row has none.
func rowIdentity(row vector) [3]string {
	identity := [3]string{"-", "-", "-"}
	if row.Request != nil {
		identity[0] = row.Request.RequestIDHex
	}
	if row.Response != nil {
		identity[1] = row.Response.RequestIDHex
	}
	if row.FrameHex != "" {
		sum := sha256.Sum256([]byte(row.FrameHex))
		identity[2] = hex.EncodeToString(sum[:])
	}
	return identity
}

// retiredRows are the published single-engine rows retired on 2026-11-28 (testdata/retired-single-engine-rows.txt):
// the only published rows allowed to be gone.
// replacedByTheExchange are the published login rows the challenge-response exchange replaced:
// the password, token and reason-4 rows. Their successors carry new names
// ("auth exchange: ...", "auth refused: unknown reason 2..4"); the guards below accept their
// absence and nothing else about them.
var replacedByTheExchange = []string{
	"auth with a password",
	"auth with a resumption token",
	"auth refused: wrong password",
	"auth refused: unknown user",
	"auth refused: invalid token",
	"auth refused: expired token",
	"auth refused: a second password on one connection",
	"auth refused: tokens unsupported",
}

// goneOnPurpose are the rows whose absence is not a moved row: the retired single-engine rows
// and the rows the exchange replaced.
func goneOnPurpose(t *testing.T) map[string]bool {
	t.Helper()
	gone := retiredRows(t)
	for _, name := range replacedByTheExchange {
		gone[name] = true
	}
	return gone
}

// retiredRows are the published rows allowed to be gone (testdata/retired-single-engine-rows.txt):
// the 254 single-engine rows retired on 2026-11-28 and the four decode rows dropped on 2026-12-03
// because no ring node produces those shapes, so they were never captures the ring refuses.
func retiredRows(t *testing.T) map[string]bool {
	t.Helper()
	raw, err := os.ReadFile("testdata/retired-single-engine-rows.txt")
	if err != nil {
		t.Fatal(err)
	}
	retired := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line != "" && !strings.HasPrefix(line, "#") {
			retired[line] = true
		}
	}
	return retired
}

// reviewedIdentityChanges are the published rows whose identity a later, reviewed change rewrote on purpose,
// with the identity the tree now carries. The pin file keeps what v0.8.1 published, so an entry here records a
// change instead of hiding one: a second change to the same row fails both pin tests, because it no longer
// matches the recorded identity. The oversize row's header now names RING_LIST rather than the retired BATCH_PUT
// (the ring-only vectors plan, owner decision 2026-12-03), and the server's refusal quotes the
// opcode's name, so the answer's text changed with the header.
var reviewedIdentityChanges = map[string][3]string{
	"an oversize request is answered by its request ID": {"-", "-", "8ae0b40738e937e2fd1fb868d80d41340bbf2cffe6c4636a01555ff9015dbef9"},
}

// movedRows lists the rows of before that are gone from after (and not retired) or whose identity changed.
func movedRows(before []vector, after map[string]vector, retired map[string]bool) []string {
	var moved []string
	for _, row := range before {
		current, kept := after[row.Name]
		if !kept {
			if !retired[row.Name] {
				moved = append(moved, fmt.Sprintf("%q is gone", row.Name))
			}
			continue
		}
		if was, now := rowIdentity(row), rowIdentity(current); was != now {
			if reviewed, ok := reviewedIdentityChanges[row.Name]; ok && now == reviewed {
				continue
			}
			moved = append(moved, fmt.Sprintf("%q: request id, response id and frame sha were %v and are now %v", row.Name, was, now))
		}
	}
	return moved
}

func committedRowsByName(t *testing.T) map[string]vector {
	t.Helper()
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]vector, len(file.Vectors))
	for _, row := range file.Vectors {
		byName[row.Name] = row
	}
	return byName
}

// TestPublishedRowsKeepTheirIdentity: the 477 rows the bson library published at v0.8.1 keep their request id,
// response id and frame, as testdata/published-v0.8.1-ids.tsv pins them (no git needed, so it runs on a VM too).
// New rows go after every existing one in ringVectors.
func TestPublishedRowsKeepTheirIdentity(t *testing.T) {
	raw, err := os.ReadFile("testdata/published-v0.8.1-ids.tsv")
	if err != nil {
		t.Fatal(err)
	}
	current := committedRowsByName(t)
	retired := goneOnPurpose(t)
	pinned := 0
	var moved []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			t.Fatalf("pinned line %q has %d fields, want 4", line, len(fields))
		}
		pinned++
		row, kept := current[fields[0]]
		if !kept {
			if !retired[fields[0]] {
				moved = append(moved, fmt.Sprintf("%q is gone", fields[0]))
			}
		} else if got := rowIdentity(row); got != [3]string{fields[1], fields[2], fields[3]} {
			if reviewed, ok := reviewedIdentityChanges[fields[0]]; ok && got == reviewed {
				continue
			}
			moved = append(moved, fmt.Sprintf("%q: pinned %v, now %v", fields[0], fields[1:], got))
		}
	}
	if pinned != 477 {
		t.Fatalf("the pin holds %d rows, want the 477 of v0.8.1", pinned)
	}
	if len(moved) > 0 {
		t.Fatalf("%d published rows changed (put new vector builders after every existing one in ringVectors):\n  %s", len(moved), joinLines(moved))
	}
}

// TestRowsOnNextKeepTheirIdentity is the same guard against whatever next holds now, when git and the next branch
// are there (they are not on a VM, which ships no .git).
func TestRowsOnNextKeepTheirIdentity(t *testing.T) {
	published, err := exec.Command("git", "show", "next:clients/testdata/driver-vectors/v1.json").Output()
	if err != nil {
		t.Skipf("no next branch to compare with (published tree, a VM without .git, or a clone without it): %v", err)
	}
	before, err := decodeVectorFile(published)
	if err != nil {
		t.Fatalf("next's corpus: %v", err)
	}
	if moved := movedRows(before.Vectors, committedRowsByName(t), goneOnPurpose(t)); len(moved) > 0 {
		t.Fatalf("%d rows that exist on next changed (put new vector builders after every existing one in ringVectors):\n  %s", len(moved), joinLines(moved))
	}
}

// TestGeneratorModesWriteNoServerCommit: the BSON and trust modes of the command write "unknown" whatever commit the
// checkout is at (a private hash in these two public files would be published by sync-bson-library.sh), and the
// committed files' own server_commit is not copied into the freshness comparisons: TestBSONCorpusMatchesCommitted and
// TestTrustCorpusMatchesCommitted pass vectorsServerCommit, and the test below checks the committed files directly.
func TestGeneratorModesWriteNoServerCommit(t *testing.T) {
	for _, mode := range []struct{ flag, dir, name string }{{"-bson-out", "bson-vectors", "bson"}, {"-trust-out", "trust-vectors", "trust"}} {
		out := filepath.Join(t.TempDir(), mode.dir)
		var stdout, stderr bytes.Buffer
		if err := run([]string{mode.flag, out}, &stdout, &stderr); err != nil {
			t.Fatalf("%s: %v\n%s", mode.flag, err, stderr.String())
		}
		raw, err := os.ReadFile(filepath.Join(out, "v1.json"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(raw, []byte(`"server_commit": "`+vectorsServerCommit+`"`)) {
			t.Errorf("the %s mode wrote a server_commit other than %q", mode.name, vectorsServerCommit)
		}
	}
}

// TestEveryCommittedCorpusCarriesNoServerCommit: the BSON and trust corpora are public too (sync-bson-library.sh copies
// the BSON one into the bson library), so all committed corpora say "unknown" (owner rulings 2026-11-21 and 2026-11-26).
func TestEveryCommittedCorpusCarriesNoServerCommit(t *testing.T) {
	bsonCorpus, err := decodeBSONCorpus(committedBSONCorpus(t))
	if err != nil {
		t.Fatal(err)
	}
	trust, err := decodeTrustCorpus(committedTrustCorpus(t))
	if err != nil {
		t.Fatal(err)
	}
	if bsonCorpus.ServerCommit != vectorsServerCommit || trust.ServerCommit != vectorsServerCommit {
		t.Fatalf("server_commit is %q in the BSON corpus and %q in the trust corpus; both carry %q: regenerate with 'make bson-vectors trust-vectors'",
			bsonCorpus.ServerCommit, trust.ServerCommit, vectorsServerCommit)
	}
}
