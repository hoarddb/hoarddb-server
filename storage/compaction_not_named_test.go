package storage

import (
	"fmt"
	"strings"
	"testing"

	badger "github.com/dgraph-io/badger/v4"
)

// TestACompactionThatCouldNotNameItsTablesRefusesWritesUntilARestart: [GUARD the write refusal of a
// store whose compaction could not record its new tables in the MANIFEST names the cause and says
// writes stay refused until the node is restarted, never that the store 'accepts writes again'; red
// when it takes the general text] (BUG-0875: every later compaction is refused until the store is
// reopened, so the general promise is false and the one working fix is a restart).
func TestACompactionThatCouldNotNameItsTablesRefusesWritesUntilARestart(t *testing.T) {
	cause := fmt.Errorf("%w: level 0 holds 3 tables, its stall limit is 3, and compactions are refused until the "+
		"store is reopened: %w", badger.ErrWritesRefused,
		fmt.Errorf("%w: compaction of level 0 into level 6: injected", badger.ErrCompactionNotNamed))
	text := (&StoreRefusesWritesError{Dir: "/data/store", Cause: cause}).Error()
	isTrue(t, !strings.Contains(text, "accepts writes again"),
		"the refusal promises writes come back by themselves: %s", text)
	isTrue(t, strings.Contains(text, "until the node is restarted"),
		"the refusal does not say a restart is needed: %s", text)
	isTrue(t, strings.Contains(text, "a compaction could not record its tables in the MANIFEST"),
		"the refusal does not name the compaction in words an operator reads: %s", text)
}
