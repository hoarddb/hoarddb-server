package harness_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestTheRetryOfAMajorityRefusalNeverRetriesADeclarationRefusal pins isNoQuorum by code first: the two
// refusals of a declaration read are never sent again, however their cause text reads, and the refusals a
// driver does send again are.
func TestTheRetryOfAMajorityRefusalNeverRetriesADeclarationRefusal(t *testing.T) {
	refuse := func(code cluster.Code, message string) error { return &cluster.Error{Code: code, Message: message} }
	rows := []struct {
		name  string
		err   error
		retry bool
	}{
		{"decl unavailable, holder silent, deadline cause", refuse(cluster.CodeDeclUnavailable, "n2 did not answer: context deadline exceeded"), false},
		{"decl unavailable, owner behind", refuse(cluster.CodeDeclUnavailable, "n2 has applied schema version 1; this node is at 2"), false},
		{"decl unavailable wrapping a majority text", refuse(cluster.CodeDeclUnavailable, "this node cannot see a majority"), false},
		{"no quorum", refuse(cluster.CodeNoQuorum, "this node cannot see a majority"), true},
		{"lease lapsed", refuse(cluster.CodeLeaseLapsed, "could not renew its lease"), true},
		{"alter unknown outcome after a leadership loss", refuse(cluster.CodeUnavailable, "the declaration write of the alter of bucket \"b\" has an unknown outcome: it is safe to repeat"), true},
		{"state refusal", refuse(cluster.CodeUnavailable, "n3 has not applied the cluster's committed schema: state_seq 9, wrote nothing"), false},
		{"sentinel wrapping a holder's no quorum", fmt.Errorf("%w: reading it from n2: %w", wire.ErrDeclUnavailable, refuse(cluster.CodeNoQuorum, "x")), false},
		{"wrapped no quorum", fmt.Errorf("alter 3: %w", refuse(cluster.CodeNoQuorum, "x")), true},
		{"plain majority text", errors.New("altering: this node cannot see a majority of the cluster's 3 voters"), true},
		{"plain deadline", errors.New("context deadline exceeded"), false},
		{"nil", nil, false},
	}
	for _, row := range rows {
		if got := isNoQuorum(row.err); got != row.retry {
			t.Errorf("%s: isNoQuorum = %v, want %v", row.name, got, row.retry)
		}
	}
}
