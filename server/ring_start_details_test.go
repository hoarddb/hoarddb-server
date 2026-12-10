package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestStartNoticeNamesTheNodeIDSourceAndReach: the start line says where the
// node id came from and, derived from the binds, whether only this machine can reach the node.
func TestStartNoticeNamesTheNodeIDSourceAndReach(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Server.NodeID, cfg.Server.NodeIDDefaulted = "build-host", true
	text := fmt.Sprint(ringStartDetails(cfg)...)
	for _, want := range []string{"build-host", "from this machine's hostname; set HOARDDB_NODE_ID to name it", "this machine only"} {
		if !strings.Contains(text, want) {
			t.Errorf("loopback start details %q lack %q", text, want)
		}
	}
	cfg.Server.NodeIDDefaulted = false
	cfg.TCP.Listen = "0.0.0.0:7433"
	text = fmt.Sprint(ringStartDetails(cfg)...)
	if strings.Contains(text, "this machine only") || strings.Contains(text, "hostname") || !strings.Contains(text, "tcp.listen=0.0.0.0:7433") {
		t.Errorf("a configured id on a wide bind must not claim 'this machine only' or a hostname id, and must list the bind: %q", text)
	}
}
