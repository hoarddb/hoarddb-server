package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Join-freeze build step 9: the refusal's text, 'nodes' and the gauge
// (join-freeze spec §6.2, §7.1, §7.2, review F-5, F-7).

// TestTheRefusalSaysWhenTheMembershipChangedMidRequest: a schema change judged
// at an epoch the report is not for is refused UNAVAILABLE with its own text.
// Guard: answer the freeze's text.
func TestTheRefusalSaysWhenTheMembershipChangedMidRequest(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	c := clusterOf(tc, 0)
	err := c.refuseSchemaChange(transport.OpCreateBucket, c.Epoch()+1)
	if err == nil {
		t.Fatal("a schema change judged at another epoch than the report's was allowed")
	}
	refused := refusalOf(t, errorFrame(transport.NewFrame(transport.OpCreateBucket, nil), err))
	if refused.Code != int(transport.ErrUnavailable) {
		t.Errorf("code %d, want UNAVAILABLE", refused.Code)
	}
	if !strings.Contains(refused.Message, "membership changed while this request was in flight") || !strings.Contains(refused.Message, "Retry") {
		t.Errorf("the refusal does not say the membership changed mid-request: %q", refused.Message)
	}
}

// TestTheProgressFigureIsAFloor: the refusal prints how many buckets have been
// copied as "at least n", never "n of m" — a holder's total is known only once
// its pass has walked its catalog, so a sum of totals can fall below the
// copies made — and prints no figure while nothing has been. Guard: print
// "%d of %d".
func TestTheProgressFigureIsAFloor(t *testing.T) {
	cases := []struct {
		copied, total int
		want          string
	}{
		{copied: 1, total: 1, want: ": at least 1 bucket of this membership change has been copied to their new places."},
		{copied: 4, total: 3, want: ": at least 4 buckets of this membership change have been copied to their new places."},
		{copied: 0, total: 9, want: "Schema changes are paused while n4 joins the cluster. Nothing was created"},
	}
	for _, tc := range cases {
		report := &joinFreezeReport{Paused: true, Joiners: []string{"n4"}, Joining: []string{"n4"}, Copied: tc.copied, Total: tc.total}
		refused := report.refusal()
		if !strings.Contains(refused, tc.want) {
			t.Errorf("copied %d, total %d: the refusal does not say %q:\n%s", tc.copied, tc.total, tc.want, refused)
		}
		if strings.Contains(refused, fmt.Sprintf(" of %d", tc.total)) {
			t.Errorf("copied %d, total %d: the refusal prints a total:\n%s", tc.copied, tc.total, refused)
		}
	}
}
