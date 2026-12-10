package wire

import (
	"bytes"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The remove-node acceptance tests of the wire package (the remove-node decisions note, section 9):
// the state-only gate of the statement, its one line, the members count, the facts line and the
// codec. The leader's sequence is the harness's (cluster/harness/remove_node_test.go).

// removeFixture is the committed state of a cluster: ids[0] bootstraps, every other id is
// registered and active, the first voters-1 of the rest vote (so ids[0..voters-1] vote), and
// database "app" is created at rf. bitsOf gives the SEEDED bits each member reports; nil reports
// none.
func removeFixture(t *testing.T, ids []string, voters int, rf int32, bitsOf func(id string) []byte) cluster.ClusterState {
	t.Helper()
	var st cluster.ClusterState
	self := bsonDoc(bsonStr("id", ids[0]), bsonI64("incarnation", 1), bsonStr("data_addr", ids[0]+":1"))
	apply(t, &st, cluster.CommandBootstrap, bsonDoc(bsonBin("cluster_id", bytes.Repeat([]byte{7}, 16)), bsonVersion(),
		bsoncore.AppendDocumentElement(nil, "self", self)))
	for i, id := range ids[1:] {
		register(t, &st, id, 1)
		setState(t, &st, id, "active")
		if i+2 <= voters {
			apply(t, &st, cluster.CommandSetVoters, bsonDoc(bsonStr("id", id), bsonBool("voting", true)))
		}
	}
	apply(t, &st, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", alterDB), bsonI64("id", int64(reconDB)),
		bsonI32("rf", rf), bsonI64("schema_version", 1)))
	for _, id := range ids {
		if bits := bitsOf(id); bits != nil {
			apply(t, &st, cluster.CommandSeeded, seedBodyOf(st, id, bits))
		}
	}
	return st
}

func removeAllBits(string) []byte { return bytes.Repeat([]byte{0xFF}, 1024) }

// removeBitsOnly is the SEEDED bits of one member and none for the others.
func removeBitsOnly(holder string) func(string) []byte {
	return func(id string) []byte {
		if id == holder {
			return removeAllBits(id)
		}
		return nil
	}
}

func removeRefused(t *testing.T, err error, code cluster.Code, words ...string) {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != code {
		t.Fatalf("got %v, want a %v refusal", err, code)
	}
	for _, word := range words {
		if !strings.Contains(refusal.Message, word) {
			t.Errorf("the refusal lacks %q: %s", word, refusal.Message)
		}
	}
}

// TestRemoveNodeRefusesAnUnknownMember: [D4: a name that is no member is NOT_FOUND and points at
// 'nodes', as the legacy codes of the MembershipOps contract say]. BREAK: treat it as removed.
func TestRemoveNodeRefusesAnUnknownMember(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3"}, 3, 2, removeAllBits)
	_, err := removeGate(st, "n9", false)
	removeRefused(t, err, cluster.CodeNotFound, "node n9 is not a member", "Nothing was changed", "Run 'nodes'")
}

// TestRemoveNodeRefusesAMemberThatIsNotDownOrDead: [D4: active, joining and leaving members are
// refused CONFLICT naming the state and the fix: stop the node, wait for 'nodes' to show it down,
// run the statement again; the state is read from the committed row]. BREAK: drop the state check
// (an active member is removed).
func TestRemoveNodeRefusesAMemberThatIsNotDownOrDead(t *testing.T) {
	for _, word := range []string{"active", "joining", "leaving"} {
		st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
		setState(t, &st, "n4", word)
		_, err := removeGate(st, "n4", false)
		removeRefused(t, err, cluster.CodeConflict, "cannot remove n4: it is "+word, "down or dead", "Nothing was changed", "'remove-node n4'")
	}
}

// TestRemoveNodeRefusesWhileAnotherMemberIsJoining: [D6: one membership change at a time while
// data moves: a join or a replace-node in progress (a joining member) refuses the removal, naming
// the joiner and 'status seeding']. BREAK: skip the joining check.
func TestRemoveNodeRefusesWhileAnotherMemberIsJoining(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4", "n5"}, 3, 2, removeAllBits)
	setState(t, &st, "n4", "down")
	setState(t, &st, "n5", "down")
	replace(t, &st, "n5", 2) // n5 is joining again, the shape a replace-node leaves
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "cannot remove n4", "n5 is joining", "one membership change", "Nothing was changed", "'status seeding'", "'remove-node n4'")
}

// TestRemoveNodeRefusesWhileCopiesAreStillBeingMade: [D6: a factor raise (or the re-replication of
// an earlier failure) in progress, seen as a copy that lacks its bit while another remaining member
// holds the pair, refuses the removal naming the database and 'describe database']. A pair the
// removed member alone holds is not copying: it is the loss gate's. BREAK: count the removed member
// as the source, or never look at copies.
func TestRemoveNodeRefusesWhileCopiesAreStillBeingMade(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, func(id string) []byte {
		if id == "n3" {
			return nil // n3 has reported nothing: its copies are being made from n1 and n2
		}
		return removeAllBits(id)
	})
	setState(t, &st, "n4", "down")
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "cannot remove n4", `database "app" is still copying`, "Nothing was changed", "'describe database app'", "'remove-node n4'")
}

// TestRemoveNodeCallsAPairOnlyTheRemovedMemberHoldsALossNotCopying: [D6c and D8: a copy that lacks
// its bit has no source when the only holder is the member being removed, so the refusal is the
// loss's and not "still copying", which would send the operator to wait for a copy that can never
// be made]. BREAK: count the removed member as a source.
func TestRemoveNodeCallsAPairOnlyTheRemovedMemberHoldsALossNotCopying(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeBitsOnly("n4"))
	setState(t, &st, "n4", "down")
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "remove-node n4 would leave", "no copy", "'remove-node n4 --accept-loss'")
	if err != nil && strings.Contains(err.Error(), "still copying") {
		t.Errorf("a pair only the removed member holds was called copying: %v", err)
	}
}

// TestRemoveNodeCountsADownHolderAsNoCopy: [D8, D13: a pair whose other copy sits on a down
// member is a loss without the flag, because a down member cannot serve a copy, and it is not
// "copying" either (a down member is no source); with the flag the line says no active member
// held it, not that only the removed member did]. BREAK: count a down member as a holder.
func TestRemoveNodeCountsADownHolderAsNoCopy(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, func(id string) []byte {
		if id == "n3" || id == "n4" {
			return removeAllBits(id)
		}
		return nil
	})
	setState(t, &st, "n3", "down")
	setState(t, &st, "n4", "down")
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "remove-node n4 would leave", "no copy")
	if sole, err := removeGate(st, "n4", true); err != nil || sole.pairs == 0 {
		t.Fatalf("with accept_loss the gate answered %+v, %v; want the pairs counted and no refusal", sole, err)
	}
}

// TestTheLeaseCountsNoRemovedMember: [D10 and F8: the member count of the lease configuration,
// which the supervisor rebuilds at every state, leaves out removed rows, because the count decides
// whether a lease is needed at all (one member leases itself)]. BREAK: len(state.Members).
func TestTheLeaseCountsNoRemovedMember(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
	setState(t, &st, "n4", "down")
	setState(t, &st, "n4", "removed")
	if got := leaseMemberCount(st); got != 3 {
		t.Fatalf("the lease counts %d members with one removed, want 3", got)
	}
}

// TestRemoveNodeRefusesToLeaveFewerThanThreeVotersAtAFactorOfTwo: [D7: removing a voter that leaves
// fewer than 3 while any database keeps 2 or more copies is refused, naming the count, the
// database, and the statement that keeps the voter ('replace-node'); the verb does not wait for a
// slot it cannot free]. BREAK: drop the check, or count the removed voter as still there.
func TestRemoveNodeRefusesToLeaveFewerThanThreeVotersAtAFactorOfTwo(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3"}, 3, 2, removeAllBits)
	setState(t, &st, "n3", "down")
	_, err := removeGate(st, "n3", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "cannot remove n3", "would leave 2 voters", `database "app"`, "replication factor 2", "at least 3",
		"Nothing was changed", "'replace-node n3 --with n3@n3:1 --key-id <key id>'")
}

// TestRemoveNodeAllowsAVoterWhileEveryDatabaseKeepsOneCopyOrTheMarginHolds: [D7: the rule is "fewer
// than 3 voters while a database is at factor 2 or more": at factor 1 a voter may go (its loss
// gate is separate, and here every pair has another holder), and with five voters one may go at
// factor 2]. BREAK: refuse whenever fewer than 3 voters would remain, whatever the factors.
func TestRemoveNodeAllowsAVoterWhileEveryDatabaseKeepsOneCopyOrTheMarginHolds(t *testing.T) {
	one := removeFixture(t, []string{"n1", "n2", "n3"}, 3, 1, removeAllBits)
	setState(t, &one, "n3", "down")
	if _, err := removeGate(one, "n3", false); err != nil {
		t.Errorf("a voter at factor 1: %v, want the removal allowed", err)
	}
	five := removeFixture(t, []string{"n1", "n2", "n3", "n4", "n5"}, 5, 2, removeAllBits)
	setState(t, &five, "n5", "down")
	if _, err := removeGate(five, "n5", false); err != nil {
		t.Errorf("one of five voters at factor 2: %v, want the removal allowed", err)
	}
}

// TestRemoveNodeRefusesTheOnlyHolderOfAPairUnlessTheLossIsAccepted: [D8: a member that alone
// holds pairs (here every pair of a factor-1 database) is refused naming the count, the database,
// the factor, the two ways forward and the exact statement with the flag; with accept_loss the
// gate lets it through and reports the loss it accepted]. BREAK: drop the check, or ignore the
// flag.
func TestRemoveNodeRefusesTheOnlyHolderOfAPairUnlessTheLossIsAccepted(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 1, removeBitsOnly("n4"))
	setState(t, &st, "n4", "down")
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "remove-node n4 would leave 8192 pairs of", `database "app" (replication factor 1)`, "no copy",
		"Nothing was changed", "start n4 again", "'remove-node n4 --accept-loss'")
	sole, err := removeGate(st, "n4", true)
	if err != nil || sole.pairs != 8192 || sole.database != "app" || sole.rf != 1 {
		t.Fatalf("with accept_loss the gate answered %+v, %v; want 8192 pairs of app at factor 1 and no refusal", sole, err)
	}
}

// TestRemoveNodeNeedsNoFlagWhenAnotherMemberHoldsEveryPair: [D8: a down member whose pairs every
// other copy also holds loses nothing, so the statement needs no flag, and the gate reports none]. BREAK:
// treat every removal as a loss.
func TestRemoveNodeNeedsNoFlagWhenAnotherMemberHoldsEveryPair(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
	setState(t, &st, "n4", "down")
	sole, err := removeGate(st, "n4", false)
	if err != nil || sole.pairs != 0 {
		t.Fatalf("a member whose pairs are all held elsewhere: %+v, %v; want no loss and no refusal", sole, err)
	}
}

// TestRemoveNodeLineSaysWhatWasRemovedAndWhatNeedsCopying: [D13: the statement's one line names the
// member and what it was, the epoch, the copying that follows and 'status seeding'; an accepted
// loss adds the count and the database]. BREAK: print a line with no epoch, or drop the loss.
func TestRemoveNodeLineSaysWhatWasRemovedAndWhatNeedsCopying(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
	line := removeLine("n4", cluster.MemberDead, st, soleCopies{})
	for _, want := range []string{"Removed n4 (it was dead; epoch " + strconv.FormatInt(st.Epoch, 10) + ")", "copy the pairs it held", "'status seeding'"} {
		if !strings.Contains(line, want) {
			t.Errorf("the line lacks %q: %s", want, line)
		}
	}
	if strings.Contains(line, "accepted the loss") {
		t.Errorf("a removal with no loss says it accepted one: %s", line)
	}
	lost := removeLine("n4", cluster.MemberDown, st, soleCopies{pairs: 12, databases: 2, database: "app", rf: 1})
	if want := "It accepted the loss of 12 pairs in 2 databases, which no active member held."; !strings.Contains(lost, want) {
		t.Errorf("the line lacks %q: %s", want, lost)
	}
}

// TestDescribeNodeCountsNoRemovedMember: [D10: the members count of describe_node and of 'status'
// leaves out a removed row, which is a record and not a member]. BREAK: count every row.
func TestDescribeNodeCountsNoRemovedMember(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
	setState(t, &st, "n4", "down")
	setState(t, &st, "n4", "removed")
	topology := NewClusterTopology("n1", staticState{state: st})
	if got := topology.view.Load().members; got != 3 {
		t.Fatalf("the topology counts %d members with one removed, want 3", got)
	}
}

// TestTheFactsOfADownMemberOfferRemoveNodeWhereTheGateWouldAllowIt: [D11: the health line names
// 'remove-node <node>' for a down or dead member only when the statement would not be refused for
// the voter margin; with three voters at factor 2 it names replace-node alone, with five voters, or
// at factor 1, it offers both, and a removed member is offered neither]. BREAK: offer it always, or
// never.
func TestTheFactsOfADownMemberOfferRemoveNodeWhereTheGateWouldAllowIt(t *testing.T) {
	three := MembershipFacts(factsState(cluster.MemberDead, 2))
	if strings.Contains(three, "remove-node") || !strings.Contains(three, "'replace-node n2 --with n2@n2.example:4433 --key-id <key id>'") {
		t.Errorf("three voters at factor 2 with n2 dead: the facts must offer replace-node and not remove-node:\n%s", three)
	}
	one := MembershipFacts(factsState(cluster.MemberDead, 1))
	if !strings.Contains(one, "If n2 is not coming back, run 'remove-node n2' to take it out") {
		t.Errorf("three voters at factor 1 with n2 dead: the facts lack the remove-node offer:\n%s", one)
	}
	five := factsState(cluster.MemberDown, 2)
	five.Voters = []string{"n1", "n2", "n3", "n4", "n5"}
	five.Members = append(five.Members, factsMember("n4", cluster.MemberActive), factsMember("n5", cluster.MemberActive))
	if got := MembershipFacts(five); !strings.Contains(got, "If n2 is not coming back, run 'remove-node n2' to take it out") {
		t.Errorf("five voters at factor 2 with n2 down: the facts lack the remove-node offer:\n%s", got)
	}
	gone := factsState(cluster.MemberRemoved, 1)
	if got := MembershipFacts(gone); strings.Contains(got, "remove-node") || strings.Contains(got, "n2 is") {
		t.Errorf("a removed member is named in the facts:\n%s", got)
	}
}

// TestARemoveNodeRequestCarriesAcceptLossAndOnlyReplaceAndRemoveTakeIt: [D2: remove_node takes
// node_id and an optional accept_loss written only when true, and round trips; replace_node keeps
// it; join, promote and leave still refuse it, and accept_loss written false is refused as for
// replace_node]. BREAK: leave the check as it is, or let every command take it.
func TestARemoveNodeRequestCarriesAcceptLossAndOnlyReplaceAndRemoveTakeIt(t *testing.T) {
	raw, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminRemoveNode, NodeID: "node-b", AcceptLoss: true})
	if err != nil {
		t.Fatalf("a remove_node with accept_loss does not encode: %v", err)
	}
	got, err := DecodeRingAdmin(raw)
	if err != nil || got.Cmd != AdminRemoveNode || got.NodeID != "node-b" || !got.AcceptLoss {
		t.Fatalf("decoded %+v, %v; want remove_node node-b with accept_loss", got, err)
	}
	plain, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminRemoveNode, NodeID: "node-b"})
	if err != nil || bytes.Contains(plain, []byte("accept_loss")) {
		t.Fatalf("a remove_node without the flag writes it or fails: %v", err)
	}
	for _, cmd := range []string{AdminJoin, AdminPromote, AdminLeave} {
		req := RingAdminRequest{Cmd: cmd, NodeID: "node-b", AcceptLoss: true}
		if cmd == AdminJoin {
			req.DataAddr = "node-b.example:4433"
		}
		if _, err := EncodeRingAdmin(req); err == nil || !strings.Contains(err.Error(), "accept_loss") {
			t.Errorf("%s with accept_loss encoded (%v), want a refusal naming accept_loss", cmd, err)
		}
	}
	explicitFalse, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminRemoveNode}, {Key: "node_id", Value: "node-b"}, {Key: "accept_loss", Value: false}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRingAdmin(explicitFalse); err == nil || !strings.Contains(err.Error(), "accept_loss") {
		t.Errorf("accept_loss written false decoded (%v), want a refusal naming accept_loss", err)
	}
	if !slices.Contains(membershipMembers[AdminRemoveNode], "accept_loss") {
		t.Errorf("remove_node lists %v, want accept_loss among its members", membershipMembers[AdminRemoveNode])
	}
}

// TestRemoveUnfinishedNamesWhatWasDoneAndTheRepeat: [D3 step 4: when the vote was taken and the
// row could not be committed for a reason that leaves the member as it was, the answer says the
// vote was taken, the cause, and the exact statement to run again]. BREAK: answer "Nothing was
// changed" when something was.
func TestRemoveUnfinishedNamesWhatWasDoneAndTheRepeat(t *testing.T) {
	cause := removeWouldLoseCopies("n4", soleCopies{pairs: 3, databases: 1, database: "app", rf: 1})
	err := removeUnfinished("n4", cause)
	removeRefused(t, err, cluster.CodeUnavailable, "remove-node n4 took n4 out of the vote and could not finish", "would leave 3 pairs", "Run 'remove-node n4' again")
}

// TestPutBackWordsAVoteGivenBack: [D3 step 4: a refusal that said nothing was changed is reworded
// when the vote was taken and returned, so the operator is not told a half-truth].
func TestPutBackWordsAVoteGivenBack(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4"}, 3, 2, removeAllBits)
	_, refusal := removeGate(st, "n4", false)
	err := putBack(refusal)
	removeRefused(t, err, cluster.CodeConflict, "cannot remove n4: it is active", "vote was taken and has been put back")
	if strings.Contains(err.Error(), "Nothing was changed") {
		t.Errorf("the reworded refusal still says nothing was changed: %v", err)
	}
}
