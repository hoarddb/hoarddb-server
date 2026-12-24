package cluster

import (
	"fmt"
	"strings"
	"testing"
)

// TestADownCommitStampsDownSinceAndAReturnStampsLiveSince pins the two committed epochs of a
// member: a down commit records the epoch that took the member down, a return clears it and
// records the epoch that made the member an owner candidate again, and a replace clears both
// before the new incarnation is activated.
func TestADownCommitStampsDownSinceAndAReturnStampsLiveSince(t *testing.T) {
	st := fsmCluster(t)
	row, ok := fsmMember(st, "n2")
	if !ok {
		t.Fatal("fsmCluster has no member n2")
	}
	if row.JoinedEpoch == 0 || row.LiveSinceEpoch != row.JoinedEpoch || row.DownSinceEpoch != 0 {
		t.Fatalf("active n2 after its first activation: joined_epoch=%d down_since_epoch=%d live_since_epoch=%d, want down_since_epoch 0 and live_since_epoch its activation epoch %d",
			row.JoinedEpoch, row.DownSinceEpoch, row.LiveSinceEpoch, row.JoinedEpoch)
	}
	activatedAt := row.LiveSinceEpoch

	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	row, _ = fsmMember(st, "n2")
	if st.Epoch <= activatedAt || row.DownSinceEpoch != st.Epoch || row.LiveSinceEpoch != activatedAt {
		t.Fatalf("down commit at epoch %d left down_since_epoch=%d live_since_epoch=%d, want down_since_epoch %d (the down commit) and live_since_epoch %d (the last activation)",
			st.Epoch, row.DownSinceEpoch, row.LiveSinceEpoch, st.Epoch, activatedAt)
	}
	downAt := row.DownSinceEpoch

	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	row, _ = fsmMember(st, "n2")
	if st.Epoch <= downAt || row.DownSinceEpoch != 0 || row.LiveSinceEpoch != st.Epoch {
		t.Fatalf("return at epoch %d left down_since_epoch=%d live_since_epoch=%d, want down_since_epoch 0 and live_since_epoch %d (the return)",
			st.Epoch, row.DownSinceEpoch, row.LiveSinceEpoch, st.Epoch)
	}
	returnedAt := row.LiveSinceEpoch

	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	row, _ = fsmMember(st, "n2")
	if st.Epoch <= returnedAt || row.DownSinceEpoch != st.Epoch || row.LiveSinceEpoch != returnedAt {
		t.Fatalf("second down commit at epoch %d left down_since_epoch=%d live_since_epoch=%d, want down_since_epoch %d and live_since_epoch %d",
			st.Epoch, row.DownSinceEpoch, row.LiveSinceEpoch, st.Epoch, returnedAt)
	}

	fsmApply(t, &st, CommandSetMemberState, fsmReplaceBody("n2", 2, true))
	row, _ = fsmMember(st, "n2")
	if row.State != MemberJoining || row.Incarnation != 2 {
		t.Fatalf("replace left n2 %s at incarnation %d, want joining at 2", row.State, row.Incarnation)
	}
	if row.DownSinceEpoch != 0 || row.LiveSinceEpoch != 0 {
		t.Fatalf("a replace left down_since_epoch=%d live_since_epoch=%d, want both 0", row.DownSinceEpoch, row.LiveSinceEpoch)
	}

	fsmApply(t, &st, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	row, _ = fsmMember(st, "n2")
	if row.State != MemberActive || row.Incarnation != 2 || row.DownSinceEpoch != 0 || row.LiveSinceEpoch != st.Epoch {
		t.Fatalf("activation of the replaced identity at epoch %d left state %s incarnation %d down_since_epoch=%d live_since_epoch=%d, want active at 2, down_since_epoch 0 and live_since_epoch %d",
			st.Epoch, row.State, row.Incarnation, row.DownSinceEpoch, row.LiveSinceEpoch, st.Epoch)
	}
}

// TestTheSinceEpochsAreNotWrittenBelowTheirLevel: below FeatureHoldFacts's level both epochs
// stay 0 through the commands that would stamp them, the encoded snapshot carries neither
// path, and a state that holds a value there is refused by the encoder.
func TestTheSinceEpochsAreNotWrittenBelowTheirLevel(t *testing.T) {
	below := FeatureHoldFacts.Level - 1
	levels := ru3Levels()
	st := ru3State(t, below)
	cvApply(t, &st, levels, CommandRegisterMember, fsmRegisterBody("n2", 1, "n2:1", false))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	for _, row := range st.Members {
		if row.DownSinceEpoch != 0 || row.LiveSinceEpoch != 0 {
			t.Fatalf("at cluster version %d member %s has down_since_epoch=%d live_since_epoch=%d, want both 0",
				below, row.ID, row.DownSinceEpoch, row.LiveSinceEpoch)
		}
	}

	raw, err := EncodeClusterState(st)
	if err != nil {
		t.Fatalf("a state at cluster version %d does not encode: %v", below, err)
	}
	for _, key := range []string{"down_since_epoch", "live_since_epoch"} {
		if strings.Contains(string(raw), key) {
			t.Errorf("a snapshot at cluster version %d carries %q, which needs version %d", below, key, FeatureHoldFacts.Level)
		}
	}
	back, err := DecodeClusterState(raw)
	if err != nil {
		t.Fatalf("a snapshot at cluster version %d does not decode: %v", below, err)
	}
	for _, row := range back.Members {
		if row.DownSinceEpoch != 0 || row.LiveSinceEpoch != 0 {
			t.Fatalf("decoding at cluster version %d set member %s epochs to %d and %d", below, row.ID, row.DownSinceEpoch, row.LiveSinceEpoch)
		}
	}

	for _, field := range []struct {
		key string
		set func(*ClusterState)
	}{
		{"down_since_epoch", func(s *ClusterState) { s.Members[0].DownSinceEpoch = 1 }},
		{"live_since_epoch", func(s *ClusterState) { s.Members[0].LiveSinceEpoch = 1 }},
	} {
		bad := st.clone()
		field.set(&bad)
		if _, err := EncodeClusterState(bad); err == nil {
			t.Errorf("a state at cluster version %d holding %s=1 encoded", below, field.key)
		} else if want := fmt.Sprintf("needs cluster version %d", FeatureHoldFacts.Level); !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal of %s at cluster version %d reads %q, want %q", field.key, below, err, want)
		}
	}
}

// TestFinalizeStampsEveryMemberItFinds: the command that raises the cluster to the hold facts'
// level stamps every member row it finds with the current epoch, so no row is left at 0.
func TestFinalizeStampsEveryMemberItFinds(t *testing.T) {
	levels := ru3Levels()
	st := ru3State(t, FeatureHoldFacts.Level-1)
	cvApply(t, &st, levels, CommandRegisterMember, fsmRegisterBody("n2", 1, "n2:1", false))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "active"))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n2", "down"))
	cvApply(t, &st, levels, CommandRegisterMember, fsmRegisterBody("n3", 1, "n3:1", false))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n3", "active"))
	cvApply(t, &st, levels, CommandSetMemberState, fsmSetMemberStateBody("n3", "dead"))
	if len(st.Members) != 3 {
		t.Fatalf("setup has %d members, want 3", len(st.Members))
	}
	for _, row := range st.Members {
		if row.DownSinceEpoch != 0 || row.LiveSinceEpoch != 0 {
			t.Fatalf("member %s starts at down_since_epoch=%d live_since_epoch=%d, want both 0 below the level", row.ID, row.DownSinceEpoch, row.LiveSinceEpoch)
		}
	}

	cvApply(t, &st, levels, CommandSetClusterVersion, SetClusterVersionBody(FeatureHoldFacts.Level-1, FeatureHoldFacts.Level, st.Members))
	if st.ClusterVersion != FeatureHoldFacts.Level {
		t.Fatalf("finalize left cluster version %d, want %d", st.ClusterVersion, FeatureHoldFacts.Level)
	}
	for _, row := range st.Members {
		if row.DownSinceEpoch == 0 || row.LiveSinceEpoch == 0 {
			t.Errorf("member %s is at down_since_epoch=%d live_since_epoch=%d after finalize, want no row left at 0", row.ID, row.DownSinceEpoch, row.LiveSinceEpoch)
		}
		if row.DownSinceEpoch != st.Epoch || row.LiveSinceEpoch != st.Epoch {
			t.Errorf("member %s is at down_since_epoch=%d live_since_epoch=%d after finalize at epoch %d, want both stamped with the current epoch",
				row.ID, row.DownSinceEpoch, row.LiveSinceEpoch, st.Epoch)
		}
	}
}
