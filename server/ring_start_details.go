package server

import (
	"strings"

	"github.com/hoarddb/hoarddb-server/config"
)

// ringStartDetails are the log attributes a cluster start adds to "this node started a new
// cluster": the node id and where it came from, and who can reach the node. "this machine only"
// is derived from the configured binds, never written as a constant, because a container image
// or a configuration file widens them.
func ringStartDetails(cfg *config.Config) []any {
	source := "configured"
	if cfg.Server.NodeIDDefaulted {
		source = "from this machine's hostname; set HOARDDB_NODE_ID to name it"
	}
	reach := "this machine only"
	if binds := cfg.ReachableBinds(); len(binds) > 0 {
		reach = "other machines on " + strings.Join(binds, ", ")
	}
	return []any{"node_id", cfg.Server.NodeID, "node_id_source", source, "reach", reach}
}
