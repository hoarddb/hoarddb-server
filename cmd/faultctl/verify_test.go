package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func mustLoad(t *testing.T, name string) []attempt {
	t.Helper()
	rows, err := loadAttempts("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func verdictNamed(t *testing.T, verdicts []verdict, name string) verdict {
	t.Helper()
	for _, found := range verdicts {
		if found.Name == name {
			return found
		}
	}
	t.Fatalf("no verdict named %q in %+v", name, verdicts)
	return verdict{}
}

func TestVerifyPassesTheGoldenRun(t *testing.T) {
	verdicts := verify(mustLoad(t, "acks_ok.csv"), mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second})
	if len(verdicts) != 5 {
		t.Fatalf("want one verdict per invariant I1..I5, got %+v", verdicts)
	}
	for _, found := range verdicts {
		if !found.OK {
			t.Errorf("%s failed on the golden run: %s", found.Name, found.Detail)
		}
	}
}

// Break: make the I1 loop skip ids whose last conclusive read is NOT_FOUND.
func TestVerifyFlagsAMissingAckedWrite(t *testing.T) {
	verdicts := verify(mustLoad(t, "acks_ok.csv"), mustLoad(t, "obs_missing.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second})
	found := verdictNamed(t, verdicts, "no-acked-write-lost")
	if found.OK || !strings.Contains(found.Detail, "a-2") {
		t.Fatalf("a-2 is acked and gone; want a failing no-acked-write-lost naming it, got %+v", found)
	}
}

// Break: print the declared set but still fail the verdict, or drop it from Excused.
func TestVerifyExcusesTheDeclaredLossSetAndPrintsIt(t *testing.T) {
	lost := map[string]string{"a-2": "minority side of a partition"}
	verdicts := verify(mustLoad(t, "acks_ok.csv"), mustLoad(t, "obs_missing.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second, Lost: lost})
	found := verdictNamed(t, verdicts, "no-acked-write-lost")
	if !found.OK {
		t.Fatalf("a-2 is declared lost; want OK, got %+v", found)
	}
	if len(found.Excused) != 1 || !strings.Contains(found.Excused[0], "a-2: acked applied/1 via 192.0.2.1:7433") ||
		!strings.Contains(found.Excused[0], "excused: minority side of a partition") {
		t.Fatalf("the excused id must be printed with its ack and reason, got %q", found.Excused)
	}
}

// Break: compare with > instead of treating NOT_FOUND after a served read as a regression.
func TestVerifyFlagsAStaleReadPerClient(t *testing.T) {
	verdicts := verify(mustLoad(t, "acks_ok.csv"), mustLoad(t, "obs_stale.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second})
	found := verdictNamed(t, verdicts, "reads-monotone-per-client")
	if found.OK || !strings.Contains(found.Detail, "a-1") {
		t.Fatalf("a-1 was served and then not found; want a failing reads-monotone-per-client naming it, got %+v", found)
	}
}

// Break: accept any non-empty err_code as named.
func TestVerifyFlagsAnUnnamedRefusal(t *testing.T) {
	verdicts := verify(mustLoad(t, "acks_unnamed.csv"), mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second})
	found := verdictNamed(t, verdicts, "refusals-are-named")
	if found.OK || !strings.Contains(found.Detail, "TIMEOUT") {
		t.Fatalf("a bare deadline from a live node is a violation, got %+v", found)
	}
	down := verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second, Down: []window{{From: 3500, To: 4500}}}
	if excused := verdictNamed(t, verify(mustLoad(t, "acks_unnamed.csv"), mustLoad(t, "obs_ok.csv"), down), "refusals-are-named"); !excused.OK {
		t.Fatalf("the same deadline inside a declared down window is expected, got %+v", excused)
	}
}

func TestVerifyFlagsAVocabularyBreach(t *testing.T) {
	acks := mustLoad(t, "acks_ok.csv")
	acks[0].Copies = 0
	if found := verdictNamed(t, verify(acks, mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "ack-vocabulary-sound"); found.OK {
		t.Fatalf("applied with zero copies must fail, got %+v", found)
	}
}

func TestVerifyFlagsTwoOwnersAckingOneIDAtOneEpoch(t *testing.T) {
	acks := mustLoad(t, "acks_ok.csv")
	twin := acks[0]
	twin.ServedBy = "n2"
	acks = append(acks, twin)
	if found := verdictNamed(t, verify(acks, mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "one-tail-per-pair"); found.OK {
		t.Fatalf("two owners acking a-0 at epoch 1 must fail, got %+v", found)
	}
}

func TestVerifyRefusesAHandCorruptedCSV(t *testing.T) {
	if _, err := readAttempts(strings.NewReader("client,id\nonly,two\n")); err == nil {
		t.Fatal("a file without the faultctl header must be an error, not an empty run")
	}
	bad := strings.Join(csvHeader, ",") + "\na,a-0,zero,1,1,applied,1,n1,x,1000,\n"
	if _, err := readAttempts(strings.NewReader(bad)); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("a non-numeric seq must name its line, got %v", err)
	}
}

func writeTemp(t *testing.T, name string, rows []attempt) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	var buf strings.Builder
	if err := writeAttempts(&buf, rows); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(buf.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Break: delete the "no attempted writes" refusal in runVerify.
func TestVerifyRefusesAHeaderOnlyRun(t *testing.T) {
	empty := writeTemp(t, "acks.csv", nil)
	var out strings.Builder
	err := runVerify([]string{"--acks", empty, "--obs", writeTemp(t, "obs.csv", nil)}, &out)
	if err == nil || !strings.Contains(err.Error(), empty) {
		t.Fatalf("a header-only acks file is not a clean run; want an error naming %s, got %v (output %q)", empty, err, out.String())
	}
}

// Break: delete the "no acked writes and no --lost" refusal in runVerify.
func TestVerifyRefusesARunWithNothingAcked(t *testing.T) {
	refusedOnly := writeTemp(t, "acks.csv", []attempt{{Client: "a", ID: "a-0", Seq: 0, Via: "192.0.2.1:7433", AtNs: 1000, ErrCode: "LEASE_LAPSED"}})
	obs := writeTemp(t, "obs.csv", nil)
	var out strings.Builder
	err := runVerify([]string{"--acks", refusedOnly, "--obs", obs}, &out)
	if err == nil || !strings.Contains(err.Error(), refusedOnly) {
		t.Fatalf("zero acked writes without --lost checked nothing; want an error naming %s, got %v", refusedOnly, err)
	}
}

// Break: restore `seen.Seq >= 0` as the only test in checkNoAckedWriteLost.
func TestVerifyFlagsAReadBelowTheAckedSeq(t *testing.T) {
	obs := mustLoad(t, "obs_ok.csv")
	obs[2].Seq = 0 // a-2 was acked at seq 2 and is read back as seq 0
	found := verdictNamed(t, verify(mustLoad(t, "acks_ok.csv"), obs, verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "no-acked-write-lost")
	if found.OK || !strings.Contains(found.Detail, "a-2") || !strings.Contains(found.Detail, "below") {
		t.Fatalf("a-2 read back at seq 0 after an ack of seq 2 is a lost write; want a failure naming it, got %+v", found)
	}
}

// Break: make isAcked accept only "applied".
func TestVerifyChecksEveryRecordedAckNotOnlyApplied(t *testing.T) {
	for _, outcome := range []string{"applied_degraded", "unknown"} {
		acks := mustLoad(t, "acks_ok.csv")
		acks[2].Outcome = outcome
		found := verdictNamed(t, verify(acks, mustLoad(t, "obs_missing.csv"), verifyOptions{RF: 3, MaxRefusedFor: 2 * time.Second}), "no-acked-write-lost")
		if found.OK || !strings.Contains(found.Detail, "a-2") {
			t.Errorf("a %s ack that is not readable is a lost write like H1's ledger says; got %+v", outcome, found)
		}
	}
}

// Break: change "read back as not found" to the "never read back" wording for a seq of -1.
func TestVerifyNamesAnIdReadBackAsNotFound(t *testing.T) {
	found := verdictNamed(t, verify(mustLoad(t, "acks_ok.csv"), mustLoad(t, "obs_missing.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "no-acked-write-lost")
	if !strings.Contains(found.Detail, "a-2 (read back as not found)") {
		t.Fatalf("a-2 was read and not found; want that said, got %q", found.Detail)
	}
}

// Break: drop the code test in checkRefusalsAreNamed so any code inside a down window is excused.
func TestVerifyExcusesOnlyTimeoutAndConnInsideADownWindow(t *testing.T) {
	down := verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second, Down: []window{{From: 3500, To: 4500}}}
	for code, wantOK := range map[string]bool{"TIMEOUT": true, "CONN": true, "INTERNAL": false} {
		acks := mustLoad(t, "acks_unnamed.csv")
		acks[3].ErrCode = code
		found := verdictNamed(t, verify(acks, mustLoad(t, "obs_ok.csv"), down), "refusals-are-named")
		if found.OK != wantOK {
			t.Errorf("%s inside a down window: want OK=%v, got %+v", code, wantOK, found)
		}
	}
}

func vocabulary(t *testing.T, rows ...attempt) verdict {
	t.Helper()
	return verdictNamed(t, verify(rows, mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 3, MaxRefusedFor: 2 * time.Second}), "ack-vocabulary-sound")
}

// Break: key the unknown and applied sets by id alone, as before.
func TestVerifyPairsUnknownWithAppliedPerRequest(t *testing.T) {
	unknown := attempt{Client: "a", ID: "a-0", Seq: 0, Outcome: "unknown", Copies: 0, Via: "192.0.2.1:7433", AtNs: 1000}
	applied := attempt{Client: "a", ID: "a-0", Seq: 0, Outcome: "applied", Copies: 2, Via: "192.0.2.1:7433", AtNs: 2000}
	if found := vocabulary(t, unknown, applied); found.OK || !strings.Contains(found.Detail, "a-0") {
		t.Fatalf("one request answered unknown and then applied must fail, got %+v", found)
	}
	otherRequest := applied
	otherRequest.Seq = 1
	if found := vocabulary(t, unknown, otherRequest); !found.OK {
		t.Fatalf("an unknown and an applied of different requests on one id are not a contradiction, got %+v", found)
	}
}

// Break: restore `case "":` with an empty body.
func TestVerifyFlagsARowThatIsNeitherAckedNorRefused(t *testing.T) {
	blank := attempt{Client: "a", ID: "a-0", Seq: 0, Via: "192.0.2.1:7433", AtNs: 1000}
	if found := vocabulary(t, blank); found.OK || !strings.Contains(found.Detail, "a-0") {
		t.Fatalf("an empty outcome with an empty err_code answered nothing; want a violation, got %+v", found)
	}
	refused := blank
	refused.ErrCode = "LEASE_LAPSED"
	if found := vocabulary(t, refused); !found.OK {
		t.Fatalf("a refusal (empty outcome, a code) is not an ack and not a breach, got %+v", found)
	}
}

// refusals is count refusals of client in a row, every one every milliseconds after the last.
func refusals(client string, count int, every time.Duration) []attempt {
	rows := make([]attempt, count)
	for index := range rows {
		rows[index] = attempt{Client: client, ID: client + "-x", Seq: int64(index), Via: "192.0.2.1:7433", AtNs: 10000 + int64(index)*int64(every), ErrCode: "LEASE_LAPSED"}
	}
	return rows
}

func refusedVerdict(t *testing.T, rows []attempt, maxRefusedFor time.Duration) verdict {
	t.Helper()
	return verdictNamed(t, verify(append(mustLoad(t, "acks_ok.csv"), rows...), mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: maxRefusedFor}), "refusals-are-named")
}

// The bound is a time, not a count: 500 refusals inside it pass, three spread past it fail.
// Break: compare with `>=` (a row that lasts exactly the bound fails), or count rows again.
func TestVerifyFlagsARowOfRefusalsLongerThanTheBound(t *testing.T) {
	if found := refusedVerdict(t, refusals("c", 500, 4*time.Millisecond), 2*time.Second); !found.OK {
		t.Fatalf("500 refusals in a row inside --max-refused-ms are allowed, got %+v", found)
	}
	if found := refusedVerdict(t, refusals("c", 3, time.Second), 2*time.Second); !found.OK {
		t.Fatalf("a row of refusals that lasts exactly --max-refused-ms is allowed, got %+v", found)
	}
	if found := refusedVerdict(t, refusals("c", 3, 1100*time.Millisecond), 2*time.Second); found.OK || !strings.Contains(found.Detail, "client c was refused every request in a row for longer than 2s") {
		t.Fatalf("a row of refusals that lasts 2.2 s must fail naming the client, got %+v", found)
	}
}

// DOCUMENT_EXISTS is the owner serving, so it ends a row of refusals as an acknowledgement does.
// Break: let DOCUMENT_EXISTS extend the row like any other code.
func TestVerifyDocumentExistsEndsARowOfRefusals(t *testing.T) {
	rows := refusals("c", 3, 1100*time.Millisecond)
	rows[1].ErrCode = "DOCUMENT_EXISTS"
	if found := refusedVerdict(t, rows, 2*time.Second); !found.OK {
		t.Fatalf("a refusal, DOCUMENT_EXISTS 1.1 s later and a refusal 1.1 s after that are two rows, neither over 2 s, got %+v", found)
	}
}

// Refusals inside a --disk-failed window are the fault working: they
// start no row. The same refusals outside the window still fail.
// Break: drop the isDiskFailed check from checkRefusalsAreNamed.
func TestVerifyRefusalsWhileTheDiskIsFailedAreNotBounded(t *testing.T) {
	rows := refusals("c", 7, time.Second) // 10 µs to 6 s after the epoch's 10 µs
	failed := []window{{From: rows[0].AtNs, To: rows[len(rows)-1].AtNs}}
	judged := func(windows []window) verdict {
		return verdictNamed(t, verify(append(mustLoad(t, "acks_ok.csv"), rows...), mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second, DiskFailed: windows}), "refusals-are-named")
	}
	if found := judged(failed); !found.OK {
		t.Fatalf("6 s of refusals inside a --disk-failed window must pass, got %+v", found)
	}
	elsewhere := []window{{From: rows[len(rows)-1].AtNs + 1, To: rows[len(rows)-1].AtNs + int64(time.Second)}}
	if found := judged(elsewhere); found.OK {
		t.Fatalf("6 s of refusals outside the --disk-failed window must fail, got %+v", found)
	}
}

// --max-refused-ms 0 means no bound (a deliberately full disk refuses forever).
// Break: drop the `opts.MaxRefusedFor > 0 &&` guard.
func TestVerifyMaxRefusedZeroMeansUnbounded(t *testing.T) {
	if found := refusedVerdict(t, refusals("c", 500, time.Second), 0); !found.OK {
		t.Fatalf("--max-refused-ms 0 is unbounded; 500 seconds of named refusals in a row must pass, got %+v", found)
	}
}

// Break: key the I2 stream by id alone instead of (client, id).
func TestVerifyReadsAreMonotonePerClientNotPerID(t *testing.T) {
	obs := []attempt{
		{Client: "a", ID: "a-0", Seq: 2, Via: "192.0.2.1:7433", AtNs: 5000},
		{Client: "b", ID: "a-0", Seq: 1, Via: "192.0.2.1:7433", AtNs: 6000}, // another client's older view is not a regression
		{Client: "a", ID: "a-0", Seq: 2, Via: "192.0.2.1:7433", AtNs: 7000},
	}
	if found := verdictNamed(t, verify(mustLoad(t, "acks_ok.csv"), obs, verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "reads-monotone-per-client"); !found.OK {
		t.Fatalf("two clients reading one id at different seqs is not a per-client regression, got %+v", found)
	}
	obs[2].Seq = 0
	if found := verdictNamed(t, verify(mustLoad(t, "acks_ok.csv"), obs, verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "reads-monotone-per-client"); found.OK {
		t.Fatalf("client a going 2 -> 0 on a-0 must still fail, got %+v", found)
	}
}

// Break: return OK from checkNoAckedWriteLost when obs is empty.
func TestVerifyFlagsAcksWithAHeaderOnlyReadFile(t *testing.T) {
	found := verdictNamed(t, verify(mustLoad(t, "acks_ok.csv"), nil, verifyOptions{RF: 1, MaxRefusedFor: 2 * time.Second}), "no-acked-write-lost")
	if found.OK || !strings.Contains(found.Detail, "never read back") {
		t.Fatalf("acked writes and no reads at all are not clean, got %+v", found)
	}
}

// A node that drains before a clean stop refuses new writes with STOPPING for up to stop_drain_ms, so a
// run of STOPPING is bounded by the drain plus 0.9 s and a run of any other code by --max-refused-ms.
// Break: bound STOPPING by --max-refused-ms like every other code.
func TestVerifyBoundsARowOfSTOPPINGByTheDrain(t *testing.T) {
	stopping := refusals("c", 5, 1100*time.Millisecond) // 4.4 s long
	for index := range stopping {
		stopping[index].ErrCode = "STOPPING"
	}
	verdictFor := func(rows []attempt, stopDrain time.Duration) verdict {
		return verdictNamed(t, verify(append(mustLoad(t, "acks_ok.csv"), rows...), mustLoad(t, "obs_ok.csv"), verifyOptions{RF: 1, MaxRefusedFor: 3 * time.Second, StopDrain: stopDrain}), "refusals-are-named")
	}
	if found := verdictFor(stopping, 8*time.Second); !found.OK {
		t.Errorf("4.4 s of STOPPING under an 8 s drain is allowed, got %+v", found)
	}
	if found := verdictFor(stopping, time.Second); found.OK {
		t.Error("4.4 s of STOPPING under a 1 s drain must fail: the drain plus 0.9 s is 1.9 s")
	}
	if found := verdictFor(refusals("c", 5, 1100*time.Millisecond), 8*time.Second); found.OK {
		t.Error("4.4 s of LEASE_LAPSED must fail under the 3 s bound whatever the drain")
	}
}

// runVerifyWith writes the golden run plus rows as the acks CSV of a run and returns what
// faultctl verify says about it with the extra flags.
func runVerifyWith(t *testing.T, rows []attempt, flags ...string) (string, error) {
	t.Helper()
	acksPath := filepath.Join(t.TempDir(), "acks.csv")
	acksFile, err := os.Create(acksPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeAttempts(acksFile, append(mustLoad(t, "acks_ok.csv"), rows...)); err != nil {
		t.Fatal(err)
	}
	if err := acksFile.Close(); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	err = runVerify(append([]string{"--acks", acksPath, "--obs", "testdata/obs_ok.csv"}, flags...), &out)
	return out.String(), err
}

// faultctl verify judges a run of separate server processes, possibly on other hosts, from two
// CSVs: nothing in them says how slow those hosts were, so its refusal bound is the fixed 3 s
// on every host and is not scaled by anything measured where verify or the client ran
// (BUG-1132; the harness ledger scales its own slack from the kernel's record of the one
// process its cluster runs in).
// Break: scale the default of --max-refused-ms, or change it from 3000.
func TestVerifyDefaultBoundIsThreeSecondsOnEveryHost(t *testing.T) {
	if out, err := runVerifyWith(t, refusals("c", 3, 1450*time.Millisecond)); err != nil {
		t.Fatalf("a row of refusals of 2.9 s is inside the default bound, got %v\n%s", err, out)
	}
	out, err := runVerifyWith(t, refusals("c", 3, 1550*time.Millisecond))
	if err == nil || !strings.Contains(out, "client c was refused every request in a row for longer than 3s") {
		t.Fatalf("a row of refusals of 3.1 s must fail the default bound naming 3s, got %v\n%s", err, out)
	}
}

// The bound's 0.9 s past a drain is the same fixed figure: 5 s of STOPPING passes under a
// 4.2 s drain (bound 5.1 s) and fails under a 4 s one (4.9 s).
// Break: scale the 0.9 s, or drop it.
func TestVerifyDrainSlackIsNineHundredMillisecondsOnEveryHost(t *testing.T) {
	stopping := refusals("c", 3, 2500*time.Millisecond)
	for index := range stopping {
		stopping[index].ErrCode = "STOPPING"
	}
	if out, err := runVerifyWith(t, stopping, "--stop-drain-ms", "4200"); err != nil {
		t.Fatalf("5 s of STOPPING under a 4.2 s drain is inside drain + 0.9 s, got %v\n%s", err, out)
	}
	if out, err := runVerifyWith(t, stopping, "--stop-drain-ms", "4000"); err == nil {
		t.Fatalf("5 s of STOPPING under a 4 s drain is past drain + 0.9 s and must fail, got\n%s", out)
	}
}

// The second fix let a run carry a host factor measured by a probe where the client ran
// (--host-slowness). That figure said nothing about the server processes and was unpinned at
// both ends of its range, so the flag is gone: asking for it is an error, not a silent no-op.
// Break: keep, or bring back, the --host-slowness flag.
func TestVerifyTakesNoHostSlowness(t *testing.T) {
	_, err := runVerifyWith(t, nil, "--host-slowness", "2")
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("--host-slowness 2 gave %v, want faultctl verify to refuse a flag it does not have", err)
	}
}

// scripts/ringfault/verify.sh runs faultctl verify against servers at the product's Raft timers
// (400/400/300), so it passes the bound those timers need rather than faultctl's fixed 3 s: the
// 2.1 s stop bound plus an election with one split vote, 5 x 400 + 150 = 2150 ms, so 4250 ms.
// A row of 4.2 s passes under the script's flag and
// one of 4.3 s fails (BUG-1145).
// Break: drop the script's --max-refused-ms, or set it under 4200.
func TestRingfaultVerifyScriptPassesTheProductTimersBound(t *testing.T) {
	script, err := os.ReadFile("../../../scripts/ringfault/verify.sh")
	if os.IsNotExist(err) {
		// The public export carries the module but not the repository's scripts/ tree.
		t.Skip("scripts/ringfault/verify.sh is not in this tree (the publish export)")
	}
	if err != nil {
		t.Fatal(err)
	}
	bound := ""
	if found := regexp.MustCompile(`(?m)^max_refused_ms=([0-9]+)$`).FindStringSubmatch(string(script)); found != nil {
		bound = found[1]
	}
	if bound == "" {
		t.Fatalf("scripts/ringfault/verify.sh sets no max_refused_ms for faultctl verify; the 3 s default is under the product timers' 4.25 s window")
	}
	if !strings.Contains(string(script), `--max-refused-ms "$max_refused_ms"`) {
		t.Fatalf("scripts/ringfault/verify.sh sets max_refused_ms but does not pass it to faultctl verify")
	}
	if out, err := runVerifyWith(t, refusals("c", 3, 2100*time.Millisecond), "--max-refused-ms", bound); err != nil {
		t.Fatalf("a row of refusals of 4.2 s is inside the product timers' window, got %v\n%s", err, out)
	}
	if out, err := runVerifyWith(t, refusals("c", 3, 2150*time.Millisecond), "--max-refused-ms", bound); err == nil {
		t.Fatalf("a row of refusals of 4.3 s is past the product timers' window and must fail\n%s", out)
	}
}
