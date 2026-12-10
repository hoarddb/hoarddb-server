package main

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// v12MemberRingFormatLine is the FORMAT marker hoardDB 1.2 wrote: format 14 is the ring format of
// state level 6 (cluster/wire:ringFormatOfLevel, v12Level). A directory naming it is the one 1.3
// refuses with RingFormatV12Refusal.
const v12MemberRingFormatLine = "hoarddb ring format 14\n"

// v12MemberUsersFile is a users.json in the format hoardDB before 1.3 wrote (format 1). A v1.2
// cluster member carried one even though its users lived in the cluster, and its auth.token.key
// was written unconditionally; neither file alone means the directory was a cluster-off node's.
const v12MemberUsersFile = `{"format_version":1,"term":1,"version":1,"master":"node-a","users":[]}`

// TestAV12MemberDirectoryIsRefusedForTheRingNotAsClusterOff (BUG-1128, acceptance 1 and 2): a
// stopped hoardDB 1.2 cluster member's data directory holds the two cluster-off markers
// (users.json, auth.token.key) and no auth.cluster.pepper, which this release introduced, so the
// cluster-off check matches it too. The ring's own refusal must win: it names the release that can
// read the directory (1.2), while the cluster-off text misclassifies a member and sends the
// operator to a 1.3 build that refuses the same directory on the next start. The start exits 70
// with the RingFormatV12Refusal text, and the read-only refusals leave every file as it was.
func TestAV12MemberDirectoryIsRefusedForTheRingNotAsClusterOff(t *testing.T) {
	cfg := loadStartConfigWithRoot(t)
	ringDir := filepath.Join(cfg.Storage.DataDir, "ring")
	if err := os.MkdirAll(ringDir, 0o700); err != nil {
		t.Fatalf("creating the ring directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ringDir, "FORMAT"), []byte(v12MemberRingFormatLine), 0o600); err != nil {
		t.Fatalf("writing the ring format marker: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, "users.json"), []byte(v12MemberUsersFile), 0o600); err != nil {
		t.Fatalf("writing the format-1 users file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, "auth.token.key"), []byte("the old single-node password key file\n"), 0o600); err != nil {
		t.Fatalf("writing the old password key file: %v", err)
	}
	before := dataDirFacts(t, cfg.Storage.DataDir)

	srv, err := prepare(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), io.Discard, noTerminal())
	if err == nil {
		if stopErr := srv.Stop(); stopErr != nil {
			t.Errorf("stopping the start that should have been refused: %v", stopErr)
		}
		t.Fatal("prepare accepted a v1.2 cluster member's data directory")
	}
	var refusal *wire.RingFormatV12Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("prepare = %v, want the ring's *wire.RingFormatV12Refusal, not the cluster-off refusal", err)
	}
	want := (&wire.RingFormatV12Refusal{Dir: ringDir}).Error()
	if got := err.Error(); got != want {
		t.Errorf("the refusal text\n got %q\nwant %q", got, want)
	}
	if strings.Contains(err.Error(), "was written by a node started without a cluster") {
		t.Errorf("the refusal is the cluster-off one, which misnames a member and its advice cannot work: %v", err)
	}
	if got := startFailureExitCode(err); got != cluster.DivergedExitCode {
		t.Errorf("the refused start exits %d, want %d, the ring refusal's", got, cluster.DivergedExitCode)
	}
	if after := dataDirFacts(t, cfg.Storage.DataDir); !reflect.DeepEqual(before, after) {
		for path, was := range before {
			if now, ok := after[path]; !ok || now != was {
				t.Errorf("%s changed under the refused start: was %+v, now %+v (present %v)", path, was, now, ok)
			}
		}
		for path := range after {
			if _, ok := before[path]; !ok {
				t.Errorf("%s was created by the refused start", path)
			}
		}
	}
}
