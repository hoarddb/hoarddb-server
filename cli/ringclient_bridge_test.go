package cli

import (
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestRingFailureStillReadsARingclientRefusal: dump, restore and ingest still hand ringclient's
// refusals to ringFailure, which keeps their code and exit and strips the older prefix.
func TestRingFailureStillReadsARingclientRefusal(t *testing.T) {
	refusal := &ringclient.Error{Code: cluster.CodeNotFound, Message: "there is no user \"x\""}
	failure := ringFailure(fmt.Errorf("wrapped: %w", refusal))
	if failure.Code != "NOT_FOUND" || failure.Exit != cluster.CodeNotFound.Exit() {
		t.Fatalf("code %q exit %d", failure.Code, failure.Exit)
	}
	plain := ringFailure(errors.New("ringclient: user link lost"))
	if plain.Message != "user link lost" {
		t.Fatalf("message %q, want the ringclient prefix stripped", plain.Message)
	}
}
