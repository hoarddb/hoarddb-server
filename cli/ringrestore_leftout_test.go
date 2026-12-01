package cli

import (
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// leftOutDumpFile writes a format 2 file through the stub ring of the A2 tests: a queue
// bucket, a dropping bucket and a whole dump, so its totals list three entries.
func leftOutDumpFile(t *testing.T, mutate func(*dumpStub)) string {
	t.Helper()
	stub := leftOutStub(t)
	if mutate != nil {
		mutate(stub)
	}
	outPath := filepath.Join(t.TempDir(), "left.hoarddump")
	if code, stdout, stderr := runStubDump(t, stub, "--out", outPath); code != ExitOK {
		t.Fatalf("writing the format 2 file: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	return outPath
}

// deadAddress is a loopback address nothing listens on.
func deadAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// TestRestorePrintsWhatTheDumpLeftOutTwice: restore prints the file's list before it contacts
// any server, which a run against an address nothing listens on shows (the list stands
// before the connection failure), and again after the closing line of a restore that ran.
func TestRestorePrintsWhatTheDumpLeftOutTwice(t *testing.T) {
	file := leftOutDumpFile(t, nil)

	code, _, stderr := runRingRestoreForTest(t, file, "-address", deadAddress(t), "-user", "root", "-password=x", "-insecure")
	if code == ExitOK {
		t.Fatalf("a restore against a dead address exited 0:\n%s", stderr)
	}
	heading := strings.Index(stderr, restoreLeftOutHeading)
	if heading < 0 || !strings.Contains(stderr, "  queue-messages: "+dumpQueueLeftOutLine+" (app.Orders)") || !strings.Contains(stderr, "(app.Old)") {
		t.Fatalf("a restore that could not reach a server did not print the file's list first:\n%s", stderr)
	}
	if strings.Count(stderr, restoreLeftOutHeading) != 1 {
		t.Errorf("a restore that never ran printed the list %d times, want once (before the dial):\n%s", strings.Count(stderr, restoreLeftOutHeading), stderr)
	}
	if lines := strings.Split(strings.TrimRight(stderr[:heading], "\n"), "\n"); len(lines) != 1 || lines[0] != restoreConsistencyStatement {
		t.Errorf("before the list the run printed %q, want only the consistency statement", lines)
	}

	addr, _ := newRingTestHost(t)
	code, stdout, stderr := restoreOnHost(t, addr, file)
	if code != ExitOK {
		t.Fatalf("restore: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := strings.Count(stderr, restoreLeftOutHeading); got != 2 {
		t.Fatalf("the restore printed the list %d times, want twice:\n%s", got, stderr)
	}
	first, last := strings.Index(stderr, restoreLeftOutHeading), strings.LastIndex(stderr, restoreLeftOutHeading)
	restoring, restored := strings.Index(stderr, "Restoring "), strings.Index(stderr, "Restored ")
	if restoring < 0 || restored < 0 || first > restoring || last < restored {
		t.Errorf("the list does not stand before the first write and after the closing line:\n%s", stderr)
	}
}

// TestRestoreVerifyPrintsWhatTheDumpLeftOut: restore --verify, which contacts no server,
// prints the list and carries it in --json.
func TestRestoreVerifyPrintsWhatTheDumpLeftOut(t *testing.T) {
	file := leftOutDumpFile(t, nil)
	code, stdout, stderr := runRingRestoreForTest(t, file, "--verify")
	if code != ExitOK {
		t.Fatalf("restore --verify: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	for _, want := range []string{restoreLeftOutHeading, "  queue-messages: ", "  dropped-bucket: ", "  users: " + leftOutUsersWhy, "Verified "} {
		if !strings.Contains(stdout, want) {
			t.Errorf("restore --verify does not say %q:\n%s", want, stdout)
		}
	}
	code, stdout, stderr = runRingRestoreForTest(t, file, "--verify", "--json")
	if code != ExitOK {
		t.Fatalf("restore --verify --json: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	var report restoreVerifyReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("the --json report does not parse: %v\n%s", err, stdout)
	}
	if len(report.LeftOut) != 3 {
		t.Errorf("the --json report's left_out holds %d entries, want 3: %+v", len(report.LeftOut), report.LeftOut)
	}

}

// TestRestoreOfAFormatOneFileSaysSo: a file the 1.1 releases wrote restores as before, and
// restore and restore --verify say it keeps no list of what it left out; its queue sentence
// is 1.1's.
func TestRestoreOfAFormatOneFileSaysSo(t *testing.T) {
	file := writeVerifyTestDump(t, dumpVerifyTestRecords(t, "fifoStore"), dumpVerifyTestCounts)
	code, stdout, stderr := runRingRestoreForTest(t, file, "--verify")
	if code != ExitOK {
		t.Fatalf("restore --verify of a format 1 file: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, restoreFormatOneLine) || !strings.Contains(stdout, restoreQueueLeftOutLine) {
		t.Errorf("restore --verify of a format 1 file does not say it keeps no list, with the queue sentence:\n%s", stdout)
	}
	if strings.Contains(stdout, restoreLeftOutHeading) || strings.Contains(stdout, restoreNothingLeftOutLine) {
		t.Errorf("restore --verify of a format 1 file speaks of a list it does not hold:\n%s", stdout)
	}
	_, _, stderr = runRingRestoreForTest(t, file, "-address", deadAddress(t), "-user", "root", "-password=x", "-insecure")
	if !strings.Contains(stderr, restoreFormatOneLine) {
		t.Errorf("restore of a format 1 file does not say so before it dials:\n%s", stderr)
	}
}

// TestRestoreClosingLineCountsByKind: the closing line names each kind with its count. Users
// join it when accounts are restored (dispatch C).
func TestRestoreClosingLineCountsByKind(t *testing.T) {
	file := leftOutDumpFile(t, nil)
	addr, _ := newRingTestHost(t)
	code, stdout, stderr := restoreOnHost(t, addr, file)
	if code != ExitOK {
		t.Fatalf("restore: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if want := "Restored " + file + ": databases 1, buckets 3, entities 3, elements 1 in "; !strings.Contains(stderr, want) {
		t.Errorf("the closing line is not %q...:\n%s", want, stderr)
	}
}

// TestRestoreSaysNothingAboutAggregatesRebuilding: an aggregate is maintained by the restore's
// own writes, so its value is whole when the run ends and no line says it is rebuilding. The
// --json key keeps its 1.1 name and counts the aggregates declared.
func TestRestoreSaysNothingAboutAggregatesRebuilding(t *testing.T) {
	file := leftOutDumpFile(t, func(stub *dumpStub) {
		orders := stub.declarations["app/Orders"]
		orders.Aggregates = []ringclient.AggregateInfo{{Store: "Lines", Kind: "count by", By: "Product"}}
		stub.declarations["app/Orders"] = orders
	})
	addr, _ := newRingTestHost(t)
	code, stdout, stderr := restoreOnHost(t, addr, file, "--json")
	if code != ExitOK {
		t.Fatalf("restore: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if strings.Contains(stderr, "rebuilding") {
		t.Errorf("the restore says aggregates are rebuilding:\n%s", stderr)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(stdout), &object); err != nil {
		t.Fatalf("the --json object does not parse: %v\n%s", err, stdout)
	}
	if count, isNumber := object["aggregates_rebuilding"].(float64); !isNumber || count != 1 {
		t.Errorf("--json aggregates_rebuilding is %v, want 1 (the key is kept)", object["aggregates_rebuilding"])
	}
	if _, kept := object["blob_fields_left_empty"]; !kept {
		t.Errorf("--json lost blob_fields_left_empty")
	}
	if left, isList := object["left_out"].([]any); !isList || len(left) != 3 {
		t.Errorf("--json left_out is %v, want the file's three entries", object["left_out"])
	}
}

// TestRestoreRefusesAccountsThisBuildCannotCreate: this build reads the user kind but does
// not create accounts, so a file that holds them is refused before any server is contacted
// rather than restored without them.
func TestRestoreRefusesAccountsThisBuildCannotCreate(t *testing.T) {
	header := dumpTestHeader()
	header.V = 2
	records := append([]any{header,
		&dumpSource{T: dumpKindSource, Servers: []dumpServer{stubDumpServer}, Whole: true, Users: "included"},
		&dumpUser{T: dumpKindUser, Name: "alice", Roles: []dumpUserRole{{Role: "reader", DB: "app"}}, Enabled: true, Created: header.Created},
	}, dumpVerifyTestRecords(t, "hashStore")[1:]...)
	records = append(records, &dumpTotals{T: dumpKindTotals, Users: 1, LeftOut: []dumpLeftOut{}})
	file := writeVerifyTestDump(t, records, dumpVerifyTestCounts)
	addr, accepts := countingListener(t)
	code, _, stderr := runRingRestoreForTest(t, file, "-address", addr, "-user", "root", "-password=x", "-insecure")
	if code != ExitUsage || !strings.Contains(stderr, "holds 1 user account,") || !strings.Contains(stderr, "Nothing was written") {
		t.Errorf("a file with an account: exit %d, want %d and the refusal\n%s", code, ExitUsage, stderr)
	}
	if got := accepts.Load(); got != 0 {
		t.Errorf("the restore contacted the server %d times before refusing", got)
	}
}
