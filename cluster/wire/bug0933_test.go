package wire

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-0933: the activation gate refuses a joining data member that was never ranked while any
// database keeps one copy, and lets through a witness, a replaced member and a joiner whose
// databases all keep two copies or more.

const bug0933Joiner = "n4"

// bug0933With is threeNodes (database "app" at replication factor 2) with n4 registered joining,
// as a data member or a witness, and one more database per name in rf1 at replication factor 1.
func bug0933With(t *testing.T, witness bool, rf1 ...string) cluster.ClusterState {
	t.Helper()
	st := threeNodes(t)
	apply(t, &st, cluster.CommandRegisterMember, bsonDoc(bsonStr("id", bug0933Joiner), bsonI64("incarnation", 1),
		bsonStr("data_addr", bug0933Joiner+":1"), bsonBool("witness", witness), bsonBin("placing_set", make([]byte, 1024)), bsonLevels()))
	for i, name := range rf1 {
		apply(t, &st, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", name), bsonI64("id", int64(reconDB)+1+int64(i)),
			bsonI32("rf", 1), bsonI64("schema_version", 1)))
	}
	return st
}

// isRF1Refusal reports whether err is the RF 1 activation refusal.
func isRF1Refusal(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && strings.Contains(refusal.Message, "replication factor 1")
}

func TestTheActivationGateRefusesAJoinerWhileADatabaseKeepsOneCopy(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rf1   []string
		words []string
	}{
		{"one database", []string{"solo"}, []string{`database "solo" keeps one copy`, "'alter database solo { replication_factor: 2 }'"}},
		// The committed state keeps its databases sorted by name, and the refusal names them in that order.
		{"two databases", []string{"solo", "logs"}, []string{`databases "logs", "solo" keep one copy`, "'alter database logs { replication_factor: 2 }'"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := activationRefusal(bug0933With(t, false, tc.rf1...), bug0933Joiner)
			var refusal *cluster.Error
			if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument {
				t.Fatalf("the gate answered %v, want the RF 1 refusal", err)
			}
			if errors.Is(err, ErrStillSeeding) {
				t.Fatalf("the RF 1 refusal is ErrStillSeeding, which the join and the harness wait out: %v", err)
			}
			words := append([]string{"cannot activate " + bug0933Joiner, "Nothing was changed", bug0933Joiner + " stays joining"}, tc.words...)
			for _, word := range words {
				if !strings.Contains(refusal.Message, word) {
					t.Errorf("the refusal lacks %q:\n%s", word, refusal.Message)
				}
			}
			// BUG-1035: the fix the refusal names is built in this build, so the refusal must not
			// say it is not: a developer told the way out does not exist takes another one.
			if strings.Contains(refusal.Message, "is not available in this build yet") {
				t.Errorf("the refusal says the 'alter database' it names is not available in this build:\n%s", refusal.Message)
			}
		})
	}
}

func TestTheRF1ActivationRefusalSparesWhatMovesNoSlotOfIt(t *testing.T) {
	replaced := func(t *testing.T) cluster.ClusterState {
		st := joiningNodes(t) // testSelf was ranked, went down and is replaced under its own id
		apply(t, &st, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", "solo"), bsonI64("id", int64(reconDB)+1),
			bsonI32("rf", 1), bsonI64("schema_version", 1)))
		return st
	}
	for _, tc := range []struct {
		name  string
		state func(t *testing.T) cluster.ClusterState
		id    string
	}{
		{"a witness", func(t *testing.T) cluster.ClusterState { return bug0933With(t, true, "solo") }, bug0933Joiner},
		{"databases at replication factor 2 only", func(t *testing.T) cluster.ClusterState { return bug0933With(t, false) }, bug0933Joiner},
		{"a member replaced under its own id", replaced, testSelf},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := activationRefusal(tc.state(t), tc.id); isRF1Refusal(err) {
				t.Fatalf("the gate refused %s for replication factor 1: %v", tc.id, err)
			}
		})
	}
}
