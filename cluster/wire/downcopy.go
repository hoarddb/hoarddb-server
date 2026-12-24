package wire

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// isDownCopy reports whether id is one of slot's copies at rf and is committed down in the
// table. A member that restarted (or was cut off) is listed down until the leader commits it
// active again, and at replication factor 1 it is then the slot's only copy (BUG-1055).
func isDownCopy(table *cluster.SlotTable, rf int, slot uint16, id string) bool {
	if table == nil || rf <= 0 {
		return false
	}
	for _, member := range table.Copies(slot, rf) {
		if member.ID == id {
			return member.State == cluster.MemberDown
		}
	}
	return false
}

// downCopyText is the refusal of a slot whose every copy is committed down when this node is
// one of them: the reader would be sent to bring back the node that is answering, and that
// node is running, waiting for the leader to commit it active, which Node.askActivation asks
// for by itself. Saying "a node is down, bring it back" there names the wrong fix (BUG-1055),
// so the declaration read, the four data-path refusals (BUG-1058) and the parked operation past its
// deadline (BUG-1282) share this one text.
// where is the slot as the site names it, and nothing is the site's sentence on what the
// caller did not get.
func downCopyText(where, self, nothing string) string {
	return fmt.Sprintf(
		"%s is stored on this node (%s), and the cluster still lists %s as down: it restarted or was out of reach, and it is waiting for the leader to make it active again, which it asks for by itself once its pairs are ready. %s Retry in a few seconds. Run 'nodes' to see when %s is active: it serves the slot from then on",
		where, self, self, nothing, self)
}
