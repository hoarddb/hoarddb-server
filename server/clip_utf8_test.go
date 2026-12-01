package server

import (
	"strconv"
	"strings"
	"testing"
)

// TestServerClipsCutExactlyOnARuneBoundary: checkGrantCount and the user refusals repeat a name cut at 64 bytes; with a
// three-byte rune across byte 64 the clip is the 63 bytes and the ellipsis, never a split rune.
func TestServerClipsCutExactlyOnARuneBoundary(t *testing.T) {
	sixtyThree := strings.Repeat("a", 63)
	straddling := sixtyThree + "€" + "tail"
	if got, want := clipBare(straddling), sixtyThree+"…"; got != want {
		t.Errorf("clipBare = %q, want %q", got, want)
	}
	if got, want := clipQuoted(straddling), strconv.Quote(sixtyThree)+"…"; got != want {
		t.Errorf("clipQuoted = %q, want %q", got, want)
	}
	if got := clipBare("short"); got != "short" {
		t.Errorf("a short name became %q", got)
	}
}
