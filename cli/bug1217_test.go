package cli

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// TestInsecureWarningIsPrintedOnceForDumpMembers pins BUG-1217 item 1 on the ring
// path: a dump through a multi-member cluster prints the -insecure warning once
// for the whole run, not once for each member it dials.
func TestInsecureWarningIsPrintedOnceForDumpMembers(t *testing.T) {
	nodes := startDumpCluster(t, dumpClusterOptions{advertise: true})
	seedDumpCluster(t, nodes)
	outPath := filepath.Join(t.TempDir(), "cluster.hoarddump")
	code, stdout, stderr := dumpThroughMember(t, nodes[0].driver, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump through %s: exit %d\nstdout: %s\nstderr: %s", nodes[0].id, code, stdout, stderr)
	}
	if count := strings.Count(stderr, "TLS certificate verification is disabled"); count != 1 {
		t.Fatalf("the insecure warning was printed %d times, want 1: %q", count, stderr)
	}
}

// TestDBFlagAllowsTheRunToCreateItsDatabase pins BUG-1217 item 2: --db names a
// database the same file creates first.
func TestDBFlagAllowsTheRunToCreateItsDatabase(t *testing.T) {
	addr := u52LiveServer(t)
	file := writeStatements(t, "create database app\ncreate bucket B { Name string }\nshow buckets\n")
	got := runOneShotArgs(t, addr, "", "--db", "app", "-f", file)
	if got.status != 0 {
		t.Fatalf("status %d\nstdout %q\nstderr %q", got.status, got.stdout, got.err)
	}
	for _, want := range []string{"created database app", "created bucket app.B", "B"} {
		if !strings.Contains(got.stdout, want) {
			t.Errorf("stdout lacks %q:\n%s", want, got.stdout)
		}
	}
}

// TestPipedStdinHonoursContinueOnError pins BUG-1217 item 3: a failure in piped
// standard input does not stop the run when --continue-on-error is given.
func TestPipedStdinHonoursContinueOnError(t *testing.T) {
	addr := u52LiveServer(t)
	script := "create database app\nuse app\ndescribe database nope\ncreate bucket B { Name string }\n"
	got := runOneShotArgs(t, addr, script, "--continue-on-error")
	if got.status != ExitRefused {
		t.Fatalf("status %d, want %d (the first failure); stdout %q stderr %q", got.status, ExitRefused, got.stdout, got.err)
	}
	if !strings.Contains(got.stdout, "created bucket app.B") {
		t.Fatalf("the statement after the failure did not run:\nstdout %q\nstderr %q", got.stdout, got.err)
	}
}

// TestPipedReadErrorKeepsTheFirstFailuresExitCode pins the exit-code contract for
// piped stdin under --continue-on-error: a read error after a failed statement
// must still return the first failure's exit code.
func TestPipedReadErrorKeepsTheFirstFailuresExitCode(t *testing.T) {
	session, _ := u52Session()
	WithRingContinueOnError(true)(session)
	script := "bogus statement\n" + strings.Repeat("x", 17<<20) + "\n"
	var out, errOut bytes.Buffer
	status := session.RunPiped(context.Background(), strings.NewReader(script), &out, &errOut)
	if status != ExitRefused {
		t.Fatalf("status %d, want %d (the first failure's); stderr %q", status, ExitRefused, errOut.String())
	}
	for _, want := range []string{"PARSE_ERROR", "reading the statements"} {
		if !strings.Contains(errOut.String(), want) {
			t.Errorf("stderr lacks %q: %q", want, errOut.String())
		}
	}
}

// TestHelpFindPointsToListAndGet pins BUG-1217 item 4: help find is a page that
// points a document-store user at list and get.
func TestHelpFindPointsToListAndGet(t *testing.T) {
	page, err := HelpFor("find")
	if err != nil {
		t.Fatalf("help find: %v", err)
	}
	for _, want := range []string{"help list", "help get", "find", "list"} {
		if !strings.Contains(page, want) {
			t.Errorf("help find lacks %q:\n%s", want, page)
		}
	}
	found := false
	for _, topic := range ringTopics("") {
		if topic == "find" {
			found = true
		}
	}
	if !found {
		t.Errorf("help completion does not offer find: %v", ringTopics(""))
	}
}
