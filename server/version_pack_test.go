package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// Step 11.1 (dispatch 11): a version is (term, sequence), every live apply
// and every replicating writer stamps it, and the limits refuse.

// TestPackVersionOrdersTermsBeforeSequences pins the packing: a later term
// outranks any sequence of an earlier one; within a term the sequence orders;
// term 0 packs as term 1, above every bare sequence written before versions
// were packed (which is how the case of a copy carried from before the hand-off
// is pinned: no supported path carries such a directory); the largest version
// it packs still encodes as a BSON integer inside a consistent get's answer;
// and the limits refuse, naming themselves. Guards: pack the bare term (the
// term-0 case); give the term 20 bits (the encoding case).
func TestPackVersionOrdersTermsBeforeSequences(t *testing.T) {
	mustPack := func(term, seq uint64) uint64 {
		t.Helper()
		version, err := packVersion(term, seq)
		if err != nil {
			t.Fatalf("packVersion(%d, %d): %v", term, seq, err)
		}
		return version
	}
	if later, earlier := mustPack(2, 1), mustPack(1, 1<<44-1); later <= earlier {
		t.Errorf("(2, 1) packs to %d, not above (1, 2^44-1) at %d", later, earlier)
	}
	if next, prev := mustPack(1, 41), mustPack(1, 40); next <= prev {
		t.Errorf("(1, 41) packs to %d, not above (1, 40) at %d", next, prev)
	}
	for _, seq := range []uint64{0, 1, 600, 1<<44 - 1} {
		if zero, one := mustPack(0, seq), mustPack(1, seq); zero != one {
			t.Errorf("term 0 packs (0, %d) to %d and term 1 to %d: a copy in term 0 must pack as term 1", seq, zero, one)
		}
		if packed := mustPack(0, seq); packed <= 1<<44-1 {
			t.Errorf("(0, %d) packs to %d, not above every bare sequence below 2^44", seq, packed)
		}
	}

	termLimit, seqLimit := versionLimits()
	largest := mustPack(termLimit-1, seqLimit-1)
	encoded, err := bson.Marshal(ConsistentGetResponse{Found: true, Version: largest})
	if err != nil {
		t.Fatalf("the largest version, %d, does not encode inside a consistent get's answer: %v", largest, err)
	}
	var decoded ConsistentGetResponse
	if err := bson.Unmarshal(encoded, &decoded); err != nil || decoded.Version != largest {
		t.Fatalf("the largest version decodes as %d (%v), want %d", decoded.Version, err, largest)
	}

	for _, refused := range []struct {
		term, seq uint64
		names     string
	}{
		{term: 1 << 19, seq: 1, names: "524,287 membership changes"},
		{term: 1, seq: 1 << 44, names: "2^44 entries"},
	} {
		_, err := packVersion(refused.term, refused.seq)
		if !errors.Is(err, ErrVersionLimit) || err == nil || !strings.Contains(err.Error(), refused.names) {
			t.Errorf("packVersion(%d, %d) = %v; want ErrVersionLimit naming %q", refused.term, refused.seq, err, refused.names)
		}
	}
}
