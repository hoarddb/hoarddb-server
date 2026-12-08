package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
)

// TestFollowingTheV12AdviceStarts pins the challenge-response login end to end on a
// single node and on a cluster member: the v1.2 refusal (OpenNode's, at the FORMAT marker,
// cluster/wire.TestV12RingDirectoryRefusedAtTheMarker) names the data directory to move aside and
// says to set HOARDDB_ROOT_PASSWORD, and a node that follows that advice, on an empty data
// directory, starts and its root logs in.
func TestFollowingTheV12AdviceStarts(t *testing.T) {
	for _, member := range []bool{false, true} {
		old := t.TempDir()
		refusal := (&wire.RingFormatV12Refusal{Dir: filepath.Join(old, ringDirName)}).Error()
		for _, advice := range []string{"move " + old + " aside", "set HOARDDB_ROOT_PASSWORD", "create the other accounts again"} {
			if !strings.Contains(refusal, advice) {
				t.Errorf("member=%v: the refusal %q does not say %q", member, refusal, advice)
			}
		}

		_, addr := newTCPEnabledServer(t, func(fresh *config.Config) {
			if member {
				fresh.Server.NodeID = "node-a"
				fresh.Server.Listen = ringClusterPorts(t)
				fresh.Cluster.Enabled = true
				fresh.Auth.PasswordMinLength = 0
			}
		})
		root := dialTCPServer(t, addr)
		root.login()
	}
}
