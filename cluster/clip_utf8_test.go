package cluster

import (
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// straddling is 63 ASCII bytes then a three-byte rune, so byte 64 falls inside the rune.
var straddling = strings.Repeat("a", 63) + "€" + "tail"

// TestClipOnRuneCutsExactly: the cut is at most limit bytes, ends on a rune boundary, and is the longest such prefix.
func TestClipOnRuneCutsExactly(t *testing.T) {
	sixtyThree := strings.Repeat("a", 63)
	for _, c := range []struct {
		name, text string
		limit      int
		want       string
	}{
		{"limit inside a three-byte rune", straddling, 64, sixtyThree},
		{"limit one byte into the rune", straddling, 65, sixtyThree},
		{"limit at the rune's end", straddling, 66, sixtyThree + "€"},
		{"limit past the text", "short", 64, "short"},
		{"limit equal to the text", "exact", 5, "exact"},
		{"limit zero", "text", 0, ""},
		{"empty text", "", 64, ""},
		{"a text of continuation bytes only", "\x80\x80\x80\x80", 2, ""},
		{"invalid bytes that start no rune are kept whole", "ab\xffcd", 3, "ab\xff"},
	} {
		got := ClipOnRune(c.text, c.limit)
		if got != c.want || len(got) > c.limit && c.limit < len(c.text) {
			t.Errorf("%s: ClipOnRune(%q, %d) = %q, want %q", c.name, c.text, c.limit, got, c.want)
		}
	}
	if got := ClipOnRune(straddling, 64); !utf8.ValidString(got) {
		t.Errorf("the cut %q is not valid UTF-8", got)
	}
}

// TestRefusalClipsOfTheClusterCutOnARuneBoundary: clipName and echoClipped repeat a name cut at 64 bytes with an
// ellipsis, and the cut must not fall inside a rune.
func TestRefusalClipsOfTheClusterCutOnARuneBoundary(t *testing.T) {
	sixtyThree := strings.Repeat("a", 63)
	if got, want := clipName(straddling), sixtyThree+"…"; got != want {
		t.Errorf("clipName = %q, want %q", got, want)
	}
	if got, want := echoClipped(straddling), strconv.Quote(sixtyThree)+"…"; got != want {
		t.Errorf("echoClipped = %q, want %q", got, want)
	}
	if got := clipName("short"); got != "short" {
		t.Errorf("a short name became %q", got)
	}
}
