package wire

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestSlotScansOfADatabaseThisCurrentMemberDoesNotKnowAreNotFoundAtOnce (BUG-1099): a scan of a
// database the member does not have, asked of a member that is level with the cluster (here the
// leader), means the database was dropped. The answer is NOT_FOUND in words, with no id, and it
// does not wait out the catch-up cap, because a retry would only repeat it.
// [BREAK: answer UNAVAILABLE whenever the database is unknown]
func TestSlotScansOfADatabaseThisCurrentMemberDoesNotKnowAreNotFoundAtOnce(t *testing.T) {
	node := catchUpNode(t)
	node.cl.forwardCatchUpCap = 30 * time.Second
	const unknownDB = 9999
	idInText := regexp.MustCompile(`\d{3,}`)
	for name, scan := range map[string]func() error{
		"list": func() error {
			_, err := node.listSlots(context.Background(), cluster.SlotListRequest{DBID: unknownDB, BucketID: 1})
			return err
		},
		"count": func() error {
			_, err := node.countSlots(context.Background(), cluster.SlotCountRequest{DBID: unknownDB, BucketID: 1})
			return err
		},
	} {
		began := time.Now()
		message := u39Code(t, scan(), cluster.CodeNotFound)
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("%s: NOT_FOUND took %v, want no wait", name, took)
		}
		if idInText.MatchString(message) || strings.Contains(message, "create bucket") {
			t.Errorf("%s: the refusal %q names an id or suggests creating a bucket", name, message)
		}
	}
}
