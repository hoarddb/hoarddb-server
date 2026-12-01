package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestEveryWriteOpcodeDeclaresAMemberFeatureOrThatEveryBuildHasIt is
// BUG-0576's drift test. An owner refuses a forwarded write while a member
// lacks the feature its writeOpcodeFeatures entry names, so every write
// opcode must have an entry: a feature string, or everyBuildHasIt for one
// every build runs with the same meaning. A write opcode added with no entry
// would reach an older member that runs it differently, and an entry for an
// opcode dispatch does not run, or that is not a write, is a table that has
// rotted. The write set is every opcode dispatch runs that authz.go rules a
// write (ActionWrite, ActionDBAdmin) or that the write path replicates
// (replicationRequired). Every value of the opcode byte is asked.
func TestEveryWriteOpcodeDeclaresAMemberFeatureOrThatEveryBuildHasIt(t *testing.T) {
	writes := 0
	for value := 0; value <= 0xFF; value++ {
		op := transport.Opcode(value)
		rule, ruled := opRules[op]
		ruledAWrite := ruled && (rule.Action == ActionWrite || rule.Action == ActionDBAdmin)
		write := implementsOpcode(op) && (ruledAWrite || replicationRequired(op))
		_, declared := writeOpcodeFeatures[op]
		switch {
		case write && !declared:
			t.Errorf("write opcode 0x%02X (%s) has no writeOpcodeFeatures entry: declare the member feature it needs, "+
				"or everyBuildHasIt if every build that can join the cluster runs it with the same meaning", value, op)
		case declared && !implementsOpcode(op):
			t.Errorf("writeOpcodeFeatures has an entry for opcode 0x%02X (%s), which dispatch does not run", value, op)
		case declared && !write:
			t.Errorf("writeOpcodeFeatures has an entry for opcode 0x%02X (%s), which is not a write", value, op)
		}
		if write {
			writes++
		}
	}
	if writes == 0 {
		t.Fatal("the write set is empty")
	}
}

// TestDeleteDatabaseStaysEveryBuildHasItWhileRelogDropIsExempt pins the one
// write that stays outside the member-feature gate:
// generation.go:Cluster.relogDrop logs a DELETE_DB without asking
// memberFeaturePrecheck, because refusing it would turn learning the dropped
// generations into a failure and block convergence. The exemption is safe only
// while DELETE_DB's row is everyBuildHasIt, so gating DELETE_DB first needs
// relogDrop to be gated or the exemption re-argued.
func TestDeleteDatabaseStaysEveryBuildHasItWhileRelogDropIsExempt(t *testing.T) {
	if feature := writeOpcodeFeatures[transport.OpDeleteDB]; feature != everyBuildHasIt {
		t.Fatalf("writeOpcodeFeatures[DELETE_DB] = %q, not everyBuildHasIt: relogDrop logs DELETE_DB without asking "+
			"memberFeaturePrecheck, so gating DELETE_DB first needs relogDrop to be gated or the exemption re-argued", feature)
	}
}
