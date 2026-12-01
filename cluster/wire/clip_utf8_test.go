package wire

import (
	"strconv"
	"strings"
	"testing"
)

// TestWireClipsCutExactlyOnARuneBoundary: 63 ASCII bytes then a three-byte rune puts byte 64 inside the rune, so the
// clip is the 63 bytes and the ellipsis, never a split rune.
func TestWireClipsCutExactlyOnARuneBoundary(t *testing.T) {
	sixtyThree := strings.Repeat("a", 63)
	straddling := sixtyThree + "€" + "tail"
	if got, want := clipBare(straddling), sixtyThree+"…"; got != want {
		t.Errorf("clipBare = %q, want %q", got, want)
	}
	if got, want := echoClipped(straddling), strconv.Quote(sixtyThree)+"…"; got != want {
		t.Errorf("echoClipped = %q, want %q", got, want)
	}
	if got := clipBare("short"); got != "short" {
		t.Errorf("a short name became %q", got)
	}
}
