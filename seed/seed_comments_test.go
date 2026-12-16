package seed

import (
	"os"
	"strings"
	"testing"
)

// TestSeedCommentsDoNotClaimNoPriorityPush guards BUG-1184: the Go driver has
// PushHeap, so the seed's comments must say heaps are skipped by choice, not
// because the client cannot push with a priority.
func TestSeedCommentsDoNotClaimNoPriorityPush(t *testing.T) {
	const stale = "no push that takes a priority"
	for _, file := range []string{"seed.go", "model/social.go"} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		// Comments wrap across lines, so compare with comment markers and runs of
		// whitespace folded away.
		flat := strings.Join(strings.Fields(strings.ReplaceAll(string(src), "//", "")), " ")
		if strings.Contains(flat, stale) {
			t.Errorf("%s still says %q; the Go driver has PushHeap, so say heaps are skipped by choice", file, stale)
		}
	}
}
