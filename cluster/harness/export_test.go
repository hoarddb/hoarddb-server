package harness

import (
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// ScheduleLossSet is the schedule runner's declared loss set for acks, for a run at profile in
// which the schedule killed the nodes of killed at those times and the member watch recorded
// downs. A test outside the package judges the runner's rule through it.
func ScheduleLossSet(profile Profile, killed map[string]time.Time, downs []MemberDown, acks []Ack) map[string]string {
	r := &runner{s: Schedule{Profile: profile}, watch: &MemberWatch{downs: downs}}
	for node, at := range killed {
		r.kills = append(r.kills, killRecord{node: node, at: at})
	}
	return r.lossSet(acks)
}

// NodeIfRunning is nodeIfRunning for a test outside the package: a client goroutine takes a node's
// handle under the harness lock, and a node killed since it was chosen answers false instead of a
// Fatalf off the test goroutine.
func (c *Cluster) NodeIfRunning(id string) (*wire.Node, bool) { return c.nodeIfRunning(id) }
