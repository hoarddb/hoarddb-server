package main

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// ringGroupVectors reads the committed file's ring group once.
func ringGroupVectors(t *testing.T) []vector {
	t.Helper()
	file, err := decodeVectorFile(committedVectors(t))
	if err != nil {
		t.Fatal(err)
	}
	var rows []vector
	for _, row := range file.Vectors {
		if row.Group == ringGroup {
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		t.Fatalf("the committed vectors hold no %q rows; regenerate them with 'make vectors'", ringGroup)
	}
	return rows
}

// TestEveryRefusalFragmentIsInItsErrorText holds each refusal row's message_contains to the
// text of the row's own error payload. A driver asserts the fragment against the message it
// decodes (conformance leg 1, codec_test.go), so a fragment the server never writes fails
// every driver at once while the vector itself still looks right: the row "ring keyed: a node
// that cannot see a majority" asked for "quorum" and the server's NO_QUORUM text says
// "majority", which made clients/go's leg 1 red on a corpus that generated cleanly.
func TestEveryRefusalFragmentIsInItsErrorText(t *testing.T) {
	checked := 0
	for _, row := range ringGroupVectors(t) {
		if row.Error == nil || len(row.Error.MessageContains) == 0 {
			continue
		}
		if row.Response == nil {
			t.Fatalf("the vector %q declares an error and carries no response", row.Name)
		}
		failure, err := wire.DecodeRingError(ringVectorBytes(t, row.Name, row.Response.PayloadHex))
		if err != nil {
			t.Errorf("vector %q: the answer is not a ring error: %v", row.Name, err)
			continue
		}
		for _, fragment := range row.Error.MessageContains {
			checked++
			if !strings.Contains(failure.Message, fragment) {
				t.Errorf("vector %q: the message %q lacks the fragment %q it declares; the server's text is the truth, so correct the row in cmd/gen-testvectors and run 'make vectors'", row.Name, failure.Message, fragment)
			}
		}
	}
	if checked == 0 {
		t.Error("no committed ring row declares a message_contains fragment, so this rule checked nothing")
	}
}
