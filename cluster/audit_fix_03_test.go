package cluster

import "testing"

// TestAuditFix03ACommittedStarDatabaseStillApplies: the refusal of the name "*" is made when a
// command is proposed; a node replaying an entry committed by an older build must apply it the
// same way every other node did, or the catalogs would differ.
func TestAuditFix03ACommittedStarDatabaseStillApplies(t *testing.T) {
	st := fsmCluster(t)
	fsmApply(t, &st, CommandCreateDatabase, fsmCreateDatabaseBody("*", st.NextDatabaseID, 1))
}
