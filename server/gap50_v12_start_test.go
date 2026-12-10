package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestFollowingTheV12AdviceStarts pins the challenge-response login end to end on a one-node
// cluster (the only layout): the v1.2 refusal (OpenNode's, at the FORMAT marker,
// cluster/wire.TestV12RingDirectoryRefusedAtTheMarker) names the data directory to move aside and
// says to set HOARDDB_ROOT_PASSWORD, and a node that follows that advice, on an empty data
// directory, starts and its root logs in.
func TestFollowingTheV12AdviceStarts(t *testing.T) {
	old := t.TempDir()
	refusal := (&wire.RingFormatV12Refusal{Dir: filepath.Join(old, ringDirName)}).Error()
	for _, advice := range []string{"move " + old + " aside", "set HOARDDB_ROOT_PASSWORD", "create the other accounts again"} {
		if !strings.Contains(refusal, advice) {
			t.Errorf("the refusal %q does not say %q", refusal, advice)
		}
	}

	_, addr := newTCPEnabledServer(t, nil)
	root := dialTCPServer(t, addr)
	root.login()
}
