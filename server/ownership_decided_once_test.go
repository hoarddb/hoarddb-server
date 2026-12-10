package server

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/ring"
)

// A write's ownership was read twice around the join fence, so a
// membership adopted between the two reads let a write past the fence of a
// bucket its node holds no copy of.

// findBucketName is bucketNamed's search, reporting a miss instead of failing.
// A name's placement is that of its partition (ring.PartitionCount of them),
// and 2000 names of one prefix reach nearly all: a miss means the ring has no
// partition the test wants, which no longer search changes.
func findBucketName(prefix string, want func(name string) bool) (string, bool) {
	for i := 0; i < 2000; i++ {
		if name := fmt.Sprintf("%s%03d", prefix, i); want(name) {
			return name, true
		}
	}
	return "", false
}

func ownerOn(r *ring.Ring, name string) string {
	owner, err := r.Owner(placementOf(testDatabase, name).encoded)
	if err != nil {
		return ""
	}
	return owner.ID
}
