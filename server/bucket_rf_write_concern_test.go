package server

import (
	"testing"
)

// Write concern is per bucket: a write that names no concern takes the default
// of the bucket it is for, resolved by the bucket's owner, and `majority` and
// `all` count the copies of that bucket. Since D-2 (replication-stream step 7.1)
// they count the copies that are in sync and never refuse for want of copies, so
// these tests observe a concern through what the write waits for and through
// the copy count it is answered with.

// TestDefaultWriteConcernOfAnOverrideOutranksTheBucket: the per-bucket rule is
// the default, not a policy that outranks the operator's configuration.
func TestDefaultWriteConcernOfAnOverrideOutranksTheBucket(t *testing.T) {
	overridden := &Cluster{rf: 1, wcOverride: WcAll, bucketFactors: map[placementKey]int32{}}
	overridden.recordBucketFactor(placementOf("app", "wide"), 3)
	if got := overridden.defaultWriteConcern(placementOf("app", "wide")); got != WcAll {
		t.Errorf("a configured write concern of all resolved to %s on a three-copy bucket", got)
	}
	if got := overridden.defaultWriteConcern(placementOf("app", "narrow")); got != WcAll {
		t.Errorf("a configured write concern of all resolved to %s on a bucket with no factor", got)
	}

	plain := &Cluster{rf: 1, bucketFactors: map[placementKey]int32{}}
	plain.recordBucketFactor(placementOf("app", "wide"), 3)
	if got := plain.defaultWriteConcern(placementOf("app", "wide")); got != WcMajority {
		t.Errorf("the default for a three-copy bucket is %s, want majority", got)
	}
	if got := plain.defaultWriteConcern(placementOf("app", "narrow")); got != WcOne {
		t.Errorf("the default for a one-copy bucket is %s, want 1", got)
	}
}
