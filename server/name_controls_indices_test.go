package server

import (
	"testing"
)

// TestPathIndexRefusalEscapesTheName: the refusal of an index on a nested path
// names the field in its sentence, and must not repeat a control character raw.
func TestPathIndexRefusalEscapesTheName(t *testing.T) {
	text := (&pathIndexError{field: "Addr.a\x1b[2Jb"}).Error()
	for _, character := range text {
		if character == 0x1b {
			t.Fatalf("the refusal repeats an escape character raw: %q", text)
		}
	}
}
