package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// Only an answer of "applied" with no error is an acknowledgement. Everything else, a lost
// connection, a passed deadline, a refusal, an "unknown" or "applied_degraded" answer, is
// recorded as unknown: the server promised nothing the drill can hold it to.
func TestClassifyWriteAcknowledgesOnlyApplied(t *testing.T) {
	cases := []struct {
		name    string
		result  ring.WriteResult
		err     error
		outcome string
		detail  string
	}{
		{"applied", ring.WriteResult{Outcome: "applied"}, nil, outcomeAcked, ""},
		{"unknown outcome", ring.WriteResult{Outcome: "unknown"}, nil, outcomeUnknown, "outcome=unknown"},
		{"degraded", ring.WriteResult{Outcome: "applied_degraded"}, nil, outcomeUnknown, "outcome=applied_degraded"},
		{"guard refused", ring.WriteResult{Outcome: "not_applied", NotApplied: true}, nil, outcomeUnknown, "outcome=not_applied"},
		{"empty outcome", ring.WriteResult{}, nil, outcomeUnknown, "outcome="},
		{"lost connection", ring.WriteResult{}, io.ErrUnexpectedEOF, outcomeUnknown, "CONN"},
		{"deadline", ring.WriteResult{}, fmt.Errorf("insert: %w", context.DeadlineExceeded), outcomeUnknown, "TIMEOUT"},
		{"refusal", ring.WriteResult{}, &ring.Error{Code: ringwire.CodeUnavailable, Message: "starting"}, outcomeUnknown, "UNAVAILABLE"},
		{"applied with an error", ring.WriteResult{Outcome: "applied"}, errors.New("reply lost"), outcomeUnknown, "CONN"},
		{"too many connections", ring.WriteResult{}, fmt.Errorf("insert: %w", ring.ErrTooManyConnections), outcomeUnknown, "CONN"},
	}
	for _, tc := range cases {
		outcome, detail := classifyWrite(tc.result, tc.err)
		if outcome != tc.outcome || detail != tc.detail {
			t.Errorf("%s: got (%s, %s), want (%s, %s)", tc.name, outcome, detail, tc.outcome, tc.detail)
		}
	}
}

func TestClassifyReadSeparatesAbsentFromUnreadable(t *testing.T) {
	notFound := &ring.Error{Code: ringwire.CodeNotFound, Message: "no such document"}
	if state, retry := classifyReadError(notFound); state != stateAbsent || retry {
		t.Errorf("NOT_FOUND: got (%s, %v), want absent and no retry", state, retry)
	}
	for _, err := range []error{io.ErrUnexpectedEOF, context.DeadlineExceeded, &ring.Error{Code: ringwire.CodeUnavailable}} {
		if state, retry := classifyReadError(err); state != stateUnreadable || !retry {
			t.Errorf("%v: got (%s, %v), want unreadable and a retry", err, state, retry)
		}
	}
}
