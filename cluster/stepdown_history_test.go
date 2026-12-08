package cluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
)

// BUG-0814: the snapshot carries the stop bound that was in force before the latest lowering
// of step_down_ms or heartbeat_ms, so a node restored from it can wait out the leases granted
// under the larger value. fsmCluster has the default heartbeat of 100 ms.

func setSetting(t *testing.T, st *ClusterState, key string, millis int64) {
	t.Helper()
	fsmApply(t, st, CommandSetSetting, fsmDoc(fsmStr("key", key), fsmI64("value", millis)))
}

// TestTheStateRemembersTheBoundBeforeALowering: what the state keeps after each setting change.
func TestTheStateRemembersTheBoundBeforeALowering(t *testing.T) {
	type change struct {
		key    string
		millis int64
	}
	for _, tc := range []struct {
		name    string
		changes []change
		prior   int64 // PriorStopBoundMs after the last change
		atLast  bool  // PriorStopBoundSeq is the state_seq of the last change
	}{
		{"never changed", nil, 0, false},
		{"raised only", []change{{"step_down_ms", 12000}}, 0, false},
		{"raised then lowered", []change{{"step_down_ms", 12000}, {"step_down_ms", 1500}}, 12100, true},
		{"a chain keeps the largest", []change{{"step_down_ms", 12000}, {"step_down_ms", 9000}, {"step_down_ms", 3000}}, 12100, true},
		{"a raise below the old bound keeps it", []change{{"step_down_ms", 12000}, {"step_down_ms", 1500}, {"step_down_ms", 5000}}, 12100, false},
		{"a raise back to the old bound clears it", []change{{"step_down_ms", 12000}, {"step_down_ms", 1500}, {"step_down_ms", 12000}}, 0, false},
		{"a lowered heartbeat counts", []change{{"heartbeat_ms", 900}, {"heartbeat_ms", 100}}, 2900, true},
		{"an unrelated setting changes nothing", []change{{"step_down_ms", 12000}, {"step_down_ms", 1500}, {"dead_ms", 99999}}, 12100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := fsmCluster(t)
			var lowering int64
			for _, c := range tc.changes {
				setSetting(t, &st, c.key, c.millis)
				if tc.atLast {
					lowering = st.StateSeq
				}
			}
			if st.PriorStopBoundMs != tc.prior {
				t.Fatalf("PriorStopBoundMs = %d, want %d", st.PriorStopBoundMs, tc.prior)
			}
			if tc.prior == 0 && st.PriorStopBoundSeq != 0 {
				t.Fatalf("PriorStopBoundSeq = %d with nothing remembered, want 0", st.PriorStopBoundSeq)
			}
			if tc.atLast && st.PriorStopBoundSeq != lowering {
				t.Fatalf("PriorStopBoundSeq = %d, want the lowering's state_seq %d", st.PriorStopBoundSeq, lowering)
			}
			if tc.prior > 0 && (st.PriorStopBoundSeq < 1 || st.PriorStopBoundSeq > st.StateSeq) {
				t.Fatalf("PriorStopBoundSeq = %d outside 1..%d", st.PriorStopBoundSeq, st.StateSeq)
			}
		})
	}
}

// TestASnapshotTakenAfterALoweringCarriesTheLargerBound: the history survives the snapshot file,
// byte for byte on a second encode. [BUG-0814: the restored state had only the lowered value]
func TestASnapshotTakenAfterALoweringCarriesTheLargerBound(t *testing.T) {
	st := fsmCluster(t)
	setSetting(t, &st, "step_down_ms", 12000)
	setSetting(t, &st, "step_down_ms", 1500)
	raw, err := EncodeSnapshot(st)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := DecodeSnapshot(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if restored.PriorStopBoundMs != 12100 || restored.PriorStopBoundSeq != st.StateSeq {
		t.Fatalf("restored prior bound %d ms at seq %d, want 12100 at %d", restored.PriorStopBoundMs, restored.PriorStopBoundSeq, st.StateSeq)
	}
	again, err := EncodeSnapshot(restored)
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("a second encode changed the bytes: %v", err)
	}
}

// bodyWithInt64 returns body with the int64 element key set to value.
func bodyWithInt64(t *testing.T, body []byte, key string, value int64) []byte {
	t.Helper()
	marker := append(append([]byte{0x12}, key...), 0)
	at := bytes.Index(body, marker)
	if at < 0 {
		t.Fatalf("the state document has no %q element", key)
	}
	out := bytes.Clone(body)
	binary.LittleEndian.PutUint64(out[at+len(marker):], uint64(value))
	return out
}

// bodyWithout returns body with the int64 element key removed and the length prefix fixed.
func bodyWithout(t *testing.T, body []byte, key string) []byte {
	t.Helper()
	marker := append(append([]byte{0x12}, key...), 0)
	at := bytes.Index(body, marker)
	if at < 0 {
		t.Fatalf("the state document has no %q element", key)
	}
	out := append(bytes.Clone(body[:at]), body[at+len(marker)+8:]...)
	binary.LittleEndian.PutUint32(out, uint32(len(out)))
	return out
}

// TestASnapshotWithoutOrWithABadStopBoundHistoryIsRefused: a state document from a build
// before the field has no such key, and a value no encoder writes is damage; both are refused
// INVALID_ARGUMENT naming the key found wanting.
func TestASnapshotWithoutOrWithABadStopBoundHistoryIsRefused(t *testing.T) {
	st := fsmCluster(t)
	setSetting(t, &st, "step_down_ms", 12000)
	setSetting(t, &st, "step_down_ms", 1500)
	good := stateMustEncode(t, st)
	for _, tc := range []struct {
		name string
		body []byte
		want string
	}{
		{"an older body without either key", bodyWithout(t, bodyWithout(t, good, "prior_stop_bound_ms"), "prior_stop_bound_seq"), "prior_stop_bound_ms"},
		{"only the seq missing", bodyWithout(t, good, "prior_stop_bound_seq"), "prior_stop_bound_seq"},
		{"a negative bound", bodyWithInt64(t, good, "prior_stop_bound_ms", -1), "prior_stop_bound_ms"},
		{"a bound with no lowering seq", bodyWithInt64(t, good, "prior_stop_bound_seq", 0), "prior_stop_bound_seq"},
		{"a lowering seq in the future", bodyWithInt64(t, good, "prior_stop_bound_seq", st.StateSeq+1), "prior_stop_bound_seq"},
		{"a seq with no bound", bodyWithInt64(t, good, "prior_stop_bound_ms", 0), "prior_stop_bound_seq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeClusterState(tc.body)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != CodeInvalidArgument {
				t.Fatalf("DecodeClusterState = %v, want an INVALID_ARGUMENT refusal", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("refusal %q does not name %q", err.Error(), tc.want)
			}
		})
	}
}

// TestEncodeRefusesAStopBoundHistoryNoCommandWrites: the encoder holds the same rule as the
// decoder, so a state that could not be read back is never written.
func TestEncodeRefusesAStopBoundHistoryNoCommandWrites(t *testing.T) {
	st := fsmCluster(t)
	for name, mutate := range map[string]func(*ClusterState){
		"negative bound":      func(s *ClusterState) { s.PriorStopBoundMs, s.PriorStopBoundSeq = -1, 1 },
		"bound without seq":   func(s *ClusterState) { s.PriorStopBoundMs, s.PriorStopBoundSeq = 500, 0 },
		"seq without bound":   func(s *ClusterState) { s.PriorStopBoundMs, s.PriorStopBoundSeq = 0, 1 },
		"seq beyond the head": func(s *ClusterState) { s.PriorStopBoundMs, s.PriorStopBoundSeq = 500, s.StateSeq+1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := st
			mutate(&bad)
			if _, err := EncodeClusterState(bad); err == nil {
				t.Fatal("EncodeClusterState wrote a history the decoder refuses")
			}
		})
	}
}

// TestASnapshotFileFromBeforeTheHistoryIsABuildDifference: a whole snapshot file whose body has
// no stop bound history decodes to a refusal classified as another build's, so the node's
// start says so and gives the replace advice instead of calling the file damaged.
func TestASnapshotFileFromBeforeTheHistoryIsABuildDifference(t *testing.T) {
	st := fsmCluster(t)
	older := bodyWithout(t, bodyWithout(t, stateMustEncode(t, st), "prior_stop_bound_ms"), "prior_stop_bound_seq")
	_, err := DecodeSnapshot(forgedSnapshot(t, st, snapshotVersion, snapshotFlagBSON, older))
	if err == nil {
		t.Fatal("a snapshot without the stop bound history was accepted")
	}
	if _, difference := SnapshotBuildDifference(err); !difference {
		t.Fatalf("refusal %q is not classified as a build difference", err)
	}
	if !strings.Contains(err.Error(), "prior_stop_bound_ms") {
		t.Fatalf("refusal %q does not name the missing field", err)
	}
}
