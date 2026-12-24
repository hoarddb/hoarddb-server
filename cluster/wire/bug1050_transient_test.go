package wire_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestTheRestartTestRetriesOnlyWhatADriverSendsAgain pins transientRefusal by code first: both
// DECL_UNAVAILABLE refusals (holder silent with a deadline cause, owner behind) and the asserted state
// refusal are answers, not retries, while a missing majority is retried.
func TestTheRestartTestRetriesOnlyWhatADriverSendsAgain(t *testing.T) {
	refuse := func(code cluster.Code, message string) error { return &cluster.Error{Code: code, Message: message} }
	rows := []struct {
		name  string
		err   error
		retry bool
	}{
		{"decl unavailable, holder silent, deadline cause", refuse(cluster.CodeDeclUnavailable, "n2 did not answer: context deadline exceeded"), false},
		{"decl unavailable, owner behind", refuse(cluster.CodeDeclUnavailable, "n2 has published less than schema_version 2"), false},
		{"state refusal", refuse(cluster.CodeUnavailable, "n2 has applied state_seq 16 of 18; wrote nothing"), false},
		{"no quorum", refuse(cluster.CodeNoQuorum, "cannot see a majority"), true},
		{"lease lapsed", refuse(cluster.CodeLeaseLapsed, "lease"), true},
		{"bump timeout", refuse(cluster.CodeUnavailable, "committing the schema bump timed out; safe to repeat"), true},
		{"bump timeout as plain text", errors.New(`altering bucket "b0": it is safe to repeat: committing the schema bump of database 1 from 1 to 2: the command may have been committed: context deadline exceeded`), true},
		{"sentinel wrapping a holder's no quorum", fmt.Errorf("%w: reading it from n2: %w", wire.ErrDeclUnavailable, refuse(cluster.CodeNoQuorum, "x")), false},
		{"wrapped no quorum", fmt.Errorf("alter: %w", refuse(cluster.CodeNoQuorum, "x")), true},
		{"plain deadline", errors.New("context deadline exceeded"), false},
		{"nil", nil, false},
	}
	for _, row := range rows {
		if got := transientRefusal(row.err); got != row.retry {
			t.Errorf("%s: transientRefusal = %v, want %v", row.name, got, row.retry)
		}
	}
}
