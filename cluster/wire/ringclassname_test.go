package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestEveryClassTheHandlerAdmitsHasAName: the classes admitIn admits are exactly the nine
// writes and the nine reads DecodeRingKeyed accepts, each with its own non-empty lowercase
// name, so the verb label is a closed set of 18. The admin, membership and user classes
// never reach admitIn and get no name: a permanently-zero series for each is worse than no
// series.
func TestEveryClassTheHandlerAdmitsHasAName(t *testing.T) {
	writes := []RingClass{cluster.OpInsert, cluster.OpUpdate, cluster.OpUpsert, cluster.OpDelete,
		cluster.OpStoreVerb, cluster.OpClaim, cluster.OpAck, cluster.OpRelease, cluster.OpExtend}
	reads := []RingClass{RingClassGet, RingClassGetFields, RingClassPeek, RingClassStoreList,
		RingClassStoreCount, RingClassLeaseGet, RingClassStoreGet, RingClassNearest, RingClassAggregate}
	admitted := append(append([]RingClass{}, writes...), reads...)

	got := RingOperationsClasses()
	if len(got) != len(admitted) {
		t.Fatalf("RingOperationsClasses returned %d classes, want %d (the nine writes plus the nine reads): %x",
			len(got), len(admitted), got)
	}
	listed := map[RingClass]bool{}
	names := map[string]RingClass{}
	for _, class := range got {
		listed[class] = true
		name := RingClassName(class)
		if name == "" {
			t.Errorf("class 0x%02x reaches admitIn and has no name", class)
			continue
		}
		if name != strings.ToLower(name) || strings.ContainsAny(name, " \t") {
			t.Errorf("class 0x%02x is named %q, want a lowercase snake_case name", class, name)
		}
		if other, dup := names[name]; dup {
			t.Errorf("classes 0x%02x and 0x%02x share the name %q", other, class, name)
		}
		names[name] = class
	}
	for _, class := range admitted {
		if !listed[class] {
			t.Errorf("RingOperationsClasses leaves out class 0x%02x, which DecodeRingKeyed accepts", class)
		}
	}
	// A class admitIn never sees has no name, so an unknown class cannot widen the label set.
	if name := RingClassName(RingClassCreateBucket); name != "" {
		t.Errorf("RingClassName(create_bucket 0x%02x) is %q, want no name: no admin class reaches admitIn",
			RingClassCreateBucket, name)
	}
}
