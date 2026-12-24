package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// TestOnlyCountReachesABlobStoreField: the ring takes count and nothing else on a blobStore
// field, so no blob payload can exist on the ring and a dump has none to carry. The day a
// verb that writes a blob is admitted here, dump format 2 loses those payloads silently: the
// reserved blob kind must be built in the same change. The list is every verb takesVerb's
// switch names; a verb added there must be added here.
func TestOnlyCountReachesABlobStoreField(t *testing.T) {
	verbs := []string{
		"push", "pop", "peek", "put", "inc", "take", "get",
		"claim", "ack", "release", "extend", "lease_get",
		"list", "nearest", "aggregate", "count",
	}
	for _, verb := range verbs {
		takes := takesVerb(store.FieldBlob, verb)
		if verb == "count" && !takes {
			t.Errorf("takesVerb refuses count on a blobStore field; count is the one verb a blob field takes")
		}
		if verb != "count" && takes {
			t.Errorf("takesVerb admits %q on a blobStore field: a blob payload can now reach the ring, and a dump does not carry it. Build a blob record kind for the dump in the same change", verb)
		}
	}
}
