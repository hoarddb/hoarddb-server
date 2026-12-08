package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestLoginAtEachOfThreeNodes: one ringclient.Login logs in at every member
// of a three-node cluster through the login exchange, and each member audits a scram login. The
// login derives once: after the first node its password is gone, so the other two can only be
// reached with the keys it kept.
func TestLoginAtEachOfThreeNodes(t *testing.T) {
	auditPaths := map[string]string{}
	tr := newTrio(t, threeNodeIDs, func(id string, cfg *config.Config) {
		cfg.Audit.Enabled = true
		cfg.Audit.Output = filepath.Join(t.TempDir(), id+"-audit.jsonl")
		auditPaths[id] = cfg.Audit.Output
	})
	tr.start(rootTestPassword, "node-a")
	tr.start("", "node-b", "node-c")
	root := tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	tr.join(root, "node-b", "node-c")

	login := ringclient.NewLogin("root", rootTestPassword)
	for _, id := range threeNodeIDs {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		client, err := ringclient.Dial(ctx, ringclient.Options{Addr: tr.nodes[id].driver, Login: login, Insecure: true})
		if err != nil {
			cancel()
			t.Fatalf("the shared login on %s: %v", id, err)
		}
		if _, err := client.ShowDatabases(ctx, ringclient.PageRequest{}); err != nil {
			t.Fatalf("a request on %s after the login: %v", id, err)
		}
		cancel()
		_ = client.Close()
	}
	// Stopping a node flushes its audit log.
	tr.stop(threeNodeIDs...)
	for _, id := range threeNodeIDs {
		audit, err := os.ReadFile(auditPaths[id])
		if err != nil {
			t.Fatalf("reading %s's audit log: %v", id, err)
		}
		if !strings.Contains(string(audit), `"user":"root","result":"ok","auth_method":"scram"`) {
			t.Fatalf("%s audited no scram login of root:\n%s", id, audit)
		}
	}
}
