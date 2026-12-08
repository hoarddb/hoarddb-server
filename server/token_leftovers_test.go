package server

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/sealed"
)

// TestAMalformedClusterTokenRefusalGivesAFixThatCanBeFollowed: a sealing start still refuses a
// cluster.token that is neither sealed nor a token file. A first start writes none and nothing
// reads one, and no other build was released, so the text names none. No member holds a token to copy and no
// command makes one, so the refusal must not send the operator to another member: the fix is to
// move the file aside and start again, and the text says nothing is lost by it.
func TestAMalformedClusterTokenRefusalGivesAFixThatCanBeFollowed(t *testing.T) {
	dataDir := t.TempDir()
	tokenPath := filepath.Join(dataDir, clusterTokenFileName)
	leftover := []byte("not a token file")
	if err := os.WriteFile(tokenPath, leftover, 0o600); err != nil {
		t.Fatalf("writing the leftover cluster.token: %v", err)
	}
	master := bytes.Repeat([]byte{0x61}, 32)
	sealing := CredentialKeys{nodeMaster: &NodeMaster{bytes: master, kid: sealed.Kid(master)}, seal: true}

	err := sealing.sealCredentialFiles(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("a sealing start accepted a cluster.token that is neither sealed nor a token file")
	}
	for _, want := range []string{tokenPath, "move cluster.token aside", "start again", "a first start writes no cluster.token", "nothing uses the token in one, so nothing is lost without it"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q:\n%v", want, err)
		}
	}
	for _, removed := range []string{"earlier build", "left over", "previous release"} {
		if strings.Contains(err.Error(), removed) {
			t.Errorf("the refusal still says %q, and no other build was released:\n%v", removed, err)
		}
	}
	for _, unfollowable := range []string{"another member", "back in its place", "from a backup"} {
		if strings.Contains(err.Error(), unfollowable) {
			t.Errorf("the refusal still says %q, which no operator can act on for a file nothing uses:\n%v", unfollowable, err)
		}
	}
	after, readErr := os.ReadFile(tokenPath)
	if readErr != nil {
		t.Fatalf("reading cluster.token after the refusal: %v", readErr)
	}
	if !bytes.Equal(after, leftover) {
		t.Errorf("the refusal says nothing was changed, but cluster.token is now %q", after)
	}
}
