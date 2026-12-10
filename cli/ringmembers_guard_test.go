package cli

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
)

// The member set's three guards that a dump through a healthy cluster never reaches (BUG-0903):
// the end-of-run membership check, the refusal of a bucket name two members list, and the
// refusal of a --member that names no member.

// TestTheEndOfRunCheckRefusesWhenAMemberWentDown: a member marked down moves the epoch, so a
// run whose pages were read before the change cannot know each document was read once. The check
// a dump makes before it completes its file must refuse with exit 8. (Written by the verifier of
// the fix.)
func TestTheEndOfRunCheckRefusesWhenAMemberWentDown(t *testing.T) {
	nodes := startDumpCluster(t, dumpClusterOptions{advertise: true})
	seedDumpCluster(t, nodes)
	ctx := context.Background()
	options := ring.Options{Addr: nodes[0].driver, Login: ring.NewLogin("root", dumpClusterPassword), Insecure: true}
	entry, err := ring.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = entry.Close() }()
	set, err := openRingMembers(ctx, ringMemberDial{entry: entry, options: options, notice: io.Discard, verb: "dump"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer set.close()
	if err := set.checkUnchanged(ctx, "dump", nil); err != nil {
		t.Fatalf("the check refused a cluster whose membership did not change: %v", err)
	}
	if err := nodes[2].service.Stop(); err != nil {
		t.Fatal(err)
	}
	waitMemberDown(t, nodes[0], "node-c")
	// node-a is checked first and has applied the change waitMemberDown saw.
	err = set.checkUnchanged(ctx, "dump", nil)
	if err == nil {
		t.Fatal("the end-of-run check passed after node-c was marked down")
	}
	failed := ringFailure(err)
	if failed.Exit != ExitUnavailable || !strings.Contains(failed.Message, "membership changed while the dump ran") {
		t.Errorf("the check answered exit %d %q; want exit %d and the membership-changed text", failed.Exit, failed.Message, ExitUnavailable)
	}
}

// TestAMemberFlagThatNamesNoMemberIsRefused: a --member with a mistyped id would be ignored while
// the member it meant is refused for having no address; it is refused itself, naming the members.
func TestAMemberFlagThatNamesNoMemberIsRefused(t *testing.T) {
	addr, client := newRingDriverHost(t)
	dumpTestDatabase(t, client, "app")
	outPath := filepath.Join(t.TempDir(), "never.hoarddump")
	code, stdout, stderr := dumpOnHost(t, addr, "--out", outPath, "--member", "nope=127.0.0.1:1")
	if code != ExitUsage || !strings.Contains(stderr, `--member names "nope", which is not a data member of this cluster`) {
		t.Errorf("--member nope: exit %d, want %d and the not-a-member text\nstdout: %s\nstderr: %s", code, ExitUsage, stdout, stderr)
	}
	requireNoDumpFile(t, outPath)
}
