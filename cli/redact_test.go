package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"
)

const (
	canaryLogin    = "CANARY-LOGIN-0001"
	canaryNew      = "CANARY-NEWPW-0002"
	canaryAwkward  = `CANARY-"AWK"-<&>-0003`
	canaryDocument = "CANARY-STORED-0004"
)

func TestSecretSetRedactsRawJSONAndQuotedForms(t *testing.T) {
	set := newSecretSet()
	if !set.Add(canaryAwkward) {
		t.Fatal("a value of 8 bytes or more must be protected")
	}
	jsonForm, err := json.Marshal(canaryAwkward)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"raw":  "failed for " + canaryAwkward + " twice",
		"json": "failed " + string(jsonForm),
		"slog": slogLine(t, canaryAwkward),
	} {
		got := set.Redact(text)
		if strings.Contains(got, "AWK") || !strings.Contains(got, "[REDACTED]") {
			t.Errorf("%s form not redacted: %q", name, got)
		}
	}
}

func slogLine(t *testing.T, value string) string {
	t.Helper()
	var line bytes.Buffer
	slog.New(slog.NewTextHandler(&line, nil)).Error("x", "v", value)
	return line.String()
}

func TestSecretSetIgnoresShortValues(t *testing.T) {
	set := newSecretSet()
	if set.Add("short") {
		t.Fatal("a 5-byte value must not be added")
	}
	if got := set.Redact("a short word"); got != "a short word" {
		t.Fatalf("short value shredded output: %q", got)
	}
	var warned bytes.Buffer
	set.AddCredential(&warned, "login password", "short")
	set.AddCredential(&warned, "login password", "tiny")
	if strings.Count(warned.String(), "login password") != 2 || !strings.Contains(warned.String(), "cannot be protected") {
		t.Fatalf("expected a warning per short credential, got %q", warned.String())
	}
}

func TestRedactingWriterCatchesAValueSplitAcrossWrites(t *testing.T) {
	set := newSecretSet()
	set.Add(canaryLogin)
	var out bytes.Buffer
	writer := newRedactingWriter(&out, set)
	for _, part := range []string{"password is CANARY-LO", "GIN-0001 ok\nsecond ", "line"} {
		if _, err := writer.Write([]byte(part)); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Contains(out.String(), "CANARY") {
		t.Fatalf("split value leaked: %q", out.String())
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	if want := "password is [REDACTED] ok\nsecond line"; out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}

func TestOneShotLogHandlerRedactsAndHonoursLevel(t *testing.T) {
	set := newSecretSet()
	set.Add(canaryAwkward)
	var out bytes.Buffer
	writer := newRedactingWriter(&out, set)
	logger := slog.New(oneShotLogHandler(writer, false))
	logger.Info("an info line", "v", canaryAwkward)
	logger.Error("x", "v", canaryAwkward)
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	if strings.Contains(got, "AWK") || !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("slog value leaked or was lost: %q", got)
	}
	if strings.Contains(got, "an info line") {
		t.Fatalf("a one-shot run logs warnings and errors only without --debug: %q", got)
	}
	out.Reset()
	slog.New(oneShotLogHandler(writer, true)).Debug("dbg", "v", canaryAwkward)
	if err := writer.Flush(); err != nil || !strings.Contains(out.String(), "dbg") {
		t.Fatalf("--debug must show debug records: %q %v", out.String(), err)
	}
}

// loggingReader logs the canary through slog on its first Read.
type loggingReader struct {
	rest   io.Reader
	logged bool
}

func (r *loggingReader) Read(p []byte) (int, error) {
	if !r.logged {
		r.logged = true
		slog.Error("x", "v", canaryAwkward)
	}
	return r.rest.Read(p)
}

// secretStreams fails the test when either stream carries a canary, raw or JSON-escaped.
func secretStreams(t *testing.T, name string, got oneShotRun, canaries ...string) {
	t.Helper()
	for _, canary := range canaries {
		escaped, err := json.Marshal(canary)
		if err != nil {
			t.Fatal(err)
		}
		inner := strings.Trim(string(escaped), `"`)
		for stream, text := range map[string]string{"stdout": got.stdout, "stderr": got.err} {
			if strings.Contains(text, canary) || strings.Contains(text, inner) {
				t.Errorf("%s: %s carries %q:\n%s", name, stream, canary, text)
			}
		}
	}
}

// T13: no secret of a one-shot run reaches stdout or stderr. The login password and the new
// user's password are the secrets a ring CLI holds (the cluster, bearer and session tokens
// were retired with the login tokens).
func TestOneShotNeverPrintsSecrets(t *testing.T) {
	addr := u52LiveServer(t)
	run := func(getenv func(string) string, extra ...string) oneShotRun {
		var out, errOut bytes.Buffer
		args := append([]string{"-insecure", "-address", addr, "-user", "root"}, extra...)
		status := RunMain(Invocation{Args: args, Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: getenv})
		return oneShotRun{status: status, stdout: out.String(), err: errOut.String()}
	}
	noEnv := func(string) string { return "" }
	canaries := []string{canaryLogin, canaryNew, canaryAwkward, u80RootPassword}

	t.Run("failing login with --debug", func(t *testing.T) {
		got := run(noEnv, "-password="+canaryLogin, "--debug", "-c", "show databases")
		if got.status != ExitAuth {
			t.Fatalf("status %d %q", got.status, got.err)
		}
		secretStreams(t, "login", got, canaries...)
	})
	t.Run("failing login with the password from the environment", func(t *testing.T) {
		t.Setenv("HOARDDB_ROOT_PASSWORD", canaryLogin)
		got := run(noEnv, "--debug", "-c", "show databases")
		if got.status != ExitAuth {
			t.Fatalf("status %d %q", got.status, got.err)
		}
		secretStreams(t, "env login", got, canaries...)
	})
	t.Run("a refusal that echoes the name it was given", func(t *testing.T) {
		got := run(noEnv, "-password="+u80RootPassword, "-c", "describe database "+u80RootPassword)
		if got.status == 0 || !strings.Contains(got.err, "[REDACTED]") {
			t.Fatalf("want a refusal that echoes the name, redacted: status %d %q", got.status, got.err)
		}
		secretStreams(t, "parse error", got, canaries...)
	})
	t.Run("create user with --password-file and a refusal", func(t *testing.T) {
		file := u80Passwords(t, canaryNew)
		got := run(noEnv, "-password="+u80RootPassword, "--debug", "--password-file", file,
			"-c", "create user bob roles [reader@*]", "-c", "create user bob roles [reader@*]", "-c", "show users",
			"--continue-on-error", "-c", "describe database "+canaryNew)
		if !strings.Contains(got.err, "[REDACTED]") {
			t.Fatalf("the new password was not redacted from a later refusal that echoes it: %q", got.err)
		}
		secretStreams(t, "create user", got, canaries...)
	})
	t.Run("slog called directly during the run", func(t *testing.T) {
		// The statement reader runs after the run's slog handler is installed, so a record logged
		// from its Read is one the run itself would have produced.
		var out, errOut bytes.Buffer
		reader := &loggingReader{rest: strings.NewReader("show databases\n")}
		status := RunMain(Invocation{Args: []string{"-insecure", "-address", addr, "-user", "root", "-password=" + canaryAwkward, "-f", "-"},
			Stdin: reader, Stdout: &out, Stderr: &errOut, Getenv: noEnv})
		got := oneShotRun{status: status, stdout: out.String(), err: errOut.String()}
		if !strings.Contains(got.err, "[REDACTED]") {
			t.Fatalf("the slog record did not reach the run's stderr, redacted: %q", got.err)
		}
		secretStreams(t, "slog", got, canaryAwkward)
	})
	t.Run("a stored document comes back intact", func(t *testing.T) {
		got := run(noEnv, "-password="+u80RootPassword, "-c", "create database app", "-c", "use app",
			"-c", "create bucket notes { text string }", "-c", `db.notes.insert({_id_: "n1", text: "`+canaryDocument+`"})`,
			"-c", `db.notes["n1"].get()`)
		if got.status != 0 || !strings.Contains(got.stdout, canaryDocument) {
			t.Fatalf("a document value must come back as data: status %d stdout %q stderr %q", got.status, got.stdout, got.err)
		}
	})
}

func TestShortLoginPasswordWarnsOnce(t *testing.T) {
	addr := u52LiveServer(t)
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: []string{"-insecure", "-address", addr, "-user", "root", "-password=tiny", "-c", "show databases"},
		Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitAuth || strings.Count(errOut.String(), "cannot be protected") != 1 {
		t.Fatalf("status %d stderr %q", status, errOut.String())
	}
}

// A secret that json.Marshal, the no-HTML encoder and strconv.Quote each spell differently, so
// removing any one form from secretForms leaks one of the spellings below.
func TestSecretFormsCoverEverySpelling(t *testing.T) {
	cases := map[string]string{
		"<&>\"quoted-secret": "no-html json",
		"bad\xffutf8bytes":   "strconv quote of invalid utf-8",
		"tab\there\x07bell":  "control characters",
		"abc\"defghij":       "quote",
		"line1\nline2xyz":    "newline",
	}
	for secret, name := range cases {
		set := newSecretSet()
		set.Add(secret)
		var noHTML bytes.Buffer
		encoder := json.NewEncoder(&noHTML)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode(secret); err != nil {
			t.Fatal(err)
		}
		marshaled, err := json.Marshal(secret)
		if err != nil {
			t.Fatal(err)
		}
		spellings := map[string]string{
			"raw":           secret,
			"json.Marshal":  string(marshaled),
			"json no-HTML":  strings.TrimSpace(noHTML.String()),
			"%q":            fmt.Sprintf("%q", secret),
			"%q twice":      fmt.Sprintf("%q", fmt.Sprintf("%q", secret)),
			"slog of %q":    slogLine(t, fmt.Sprintf("refused %q", secret)),
			"slog of value": slogLine(t, secret),
		}
		for form, text := range spellings {
			got := set.Redact("x " + text + " y")
			if strings.Contains(got, "defghij") || strings.Contains(got, "quoted-secret") || strings.Contains(got, "utf8bytes") ||
				strings.Contains(got, "bell") || strings.Contains(got, "line2xyz") || strings.Contains(got, "line1") {
				t.Errorf("%s (%s) leaked in the %s spelling: %q", name, secret, form, got)
			}
		}
	}
}

func TestSecretSetReplacesTheLongerOverlappingSecretWhole(t *testing.T) {
	set := newSecretSet()
	set.Add("abcdefgh")
	set.Add("abcdefghXYZ12")
	if got := set.Redact("pw=abcdefghXYZ12"); got != "pw=[REDACTED]" {
		t.Fatalf("a shorter secret left the tail of a longer one: %q", got)
	}
}

func TestSecretWithANewlineIsRedactedLineByLine(t *testing.T) {
	set := newSecretSet()
	var warned bytes.Buffer
	set.AddCredential(&warned, "login password", "first-line-secret\nshort\nsecond-line-secret")
	if warned.Len() != 0 {
		t.Fatalf("a long multi-line value must not warn: %q", warned.String())
	}
	var out bytes.Buffer
	writer := newRedactingWriter(&out, set)
	_, _ = writer.Write([]byte("a first-line-secret b\nc second-line-secret d\nshort stays\n"))
	got := out.String()
	if strings.Contains(got, "line-secret") || !strings.Contains(got, "short stays") {
		t.Fatalf("each long line is redacted on its own and short lines are left: %q", got)
	}
}

func TestTheRedactionSeamFlushesAndRestoresTheLogger(t *testing.T) {
	previous := slog.Default()
	set := newSecretSet()
	set.Add(canaryLogin)
	var out bytes.Buffer
	writer, finish := startOneShotRedaction(&out, set, false)
	if slog.Default() == previous {
		t.Fatal("the run's logger was not installed")
	}
	_, _ = writer.Write([]byte("last chunk " + canaryLogin))
	if out.Len() != 0 {
		t.Fatalf("an unfinished line was written early: %q", out.String())
	}
	finish()
	if out.String() != "last chunk [REDACTED]" {
		t.Fatalf("the final chunk without a newline was lost or leaked: %q", out.String())
	}
	if slog.Default() != previous {
		t.Fatal("the previous default logger was not restored")
	}
}

func TestOneShotRunRestoresTheDefaultLogger(t *testing.T) {
	addr := u52LiveServer(t)
	previous := slog.Default()
	runOneShotArgs(t, addr, "", "-c", "show databases")
	if slog.Default() != previous {
		t.Fatal("a one-shot run left its logger installed")
	}
}

// The client library's own messages (an unpinned member certificate, a connection limit) are
// warnings: they must reach stderr, redacted, and Info records must not.
func TestOneShotLogsWarningsButNotInfo(t *testing.T) {
	addr := u52LiveServer(t)
	var out, errOut bytes.Buffer
	reader := &levelReader{rest: strings.NewReader("show databases\n")}
	status := RunMain(Invocation{Args: []string{"-insecure", "-address", addr, "-user", "root", "-password=" + canaryAwkward, "-f", "-"},
		Stdin: reader, Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitAuth {
		t.Fatalf("status %d %q", status, errOut.String())
	}
	if !strings.Contains(errOut.String(), "driver warning") || strings.Contains(errOut.String(), "driver info") {
		t.Fatalf("Warn must show and Info must not: %q", errOut.String())
	}
	if strings.Contains(errOut.String(), "AWK") {
		t.Fatalf("the warning leaked the secret: %q", errOut.String())
	}
}

// levelReader logs a Warn and an Info record carrying the canary on its first Read.
type levelReader struct {
	rest   io.Reader
	logged bool
}

func (r *levelReader) Read(p []byte) (int, error) {
	if !r.logged {
		r.logged = true
		slog.Warn("driver warning", "v", canaryAwkward)
		slog.Info("driver info", "v", canaryAwkward)
	}
	return r.rest.Read(p)
}

// A password typed twice on the command line leaves the second copy as a leftover argument,
// which the usage message quotes: the redactor must already know the first.
func TestEarlyUsageErrorsDoNotEchoThePassword(t *testing.T) {
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: []string{"-password=" + canaryLogin, canaryLogin, "-c", "show databases"},
		Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitUsage || strings.Contains(errOut.String(), "CANARY") {
		t.Fatalf("status %d stderr %q", status, errOut.String())
	}
	errOut.Reset()
	status = RunMain(Invocation{Args: []string{"-password", canaryLogin, canaryLogin},
		Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitUsage || strings.Contains(errOut.String(), "CANARY") {
		t.Fatalf("status %d stderr %q", status, errOut.String())
	}
}

// runEarly runs args with no server and returns what reached stderr.
func runEarly(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: args, Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	return status, errOut.String()
}

// A password that starts with a dash after a bare -password is still the password, so the flag
// package never gets to echo it as an undefined flag.
func TestPasswordStartingWithADashNeverReachesStderr(t *testing.T) {
	for _, args := range [][]string{
		{"-c", "help", "-password", "-Secret12345"},
		{"-c", "help", "--password", "--Secret12345"},
		{"-c", "help", "-password", "-Secret12345", "-Secret12345"},
		// Pinned limit: "--password= X" gives an empty password and X as a leftover word, which the
		// usage message quotes. The pre-scan treats the word after an empty "=" as a secret.
		{"-c", "help", "--password=", "Secret12345"},
	} {
		_, stderr := runEarly(t, args...)
		if strings.Contains(stderr, "Secret12345") {
			t.Errorf("%v leaked: %q", args, stderr)
		}
	}
}

// A password that equals a defined flag name stays a flag: the lookup is the real flag set.
func TestBarePasswordBeforeARealFlagStillPrompts(t *testing.T) {
	status, stderr := runEarly(t, "-password", "-insecure", "-c", "help")
	if status != ExitUsage || !strings.Contains(stderr, "never prompts") {
		t.Fatalf("-insecure after a bare -password must stay a flag, leaving the bare prompt a one-shot run refuses: %d %q", status, stderr)
	}
}

func TestEarlyRedactionCoversBothPrefixesAndFlagPackageEchoes(t *testing.T) {
	for _, args := range [][]string{
		{"--password=Secret12345", "Secret12345"},
		{"-password=Secret12345", "-xSecret12345"},
		{"--password=Secret12345", "-xSecret12345"},
	} {
		status, stderr := runEarly(t, args...)
		if status != ExitUsage || strings.Contains(stderr, "Secret12345") || !strings.Contains(stderr, "[REDACTED]") {
			t.Errorf("%v: status %d stderr %q", args, status, stderr)
		}
	}
}

func TestSecretWithOnlyCarriageReturnsIsRedactedPerPart(t *testing.T) {
	set := newSecretSet()
	set.Add("first-part-secret\rsecond-part-secret")
	if got := set.Redact("a first-part-secret b second-part-secret"); strings.Contains(got, "part-secret") {
		t.Fatalf("a carriage return must split a secret too: %q", got)
	}
}

// A JSON encoder that escapes HTML, applied to a string an encoder without HTML escaping already
// wrote, spells the secret in a form neither strconv.Quote nor a single json.Marshal produces.
func TestSecretFormsIncludeHTMLEscapedJSONOfAnEscapedForm(t *testing.T) {
	secret := "<&>\"quoted-secret"
	var noHTML bytes.Buffer
	encoder := json.NewEncoder(&noHTML)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(secret); err != nil {
		t.Fatal(err)
	}
	escapedForm := strings.Trim(strings.TrimSpace(noHTML.String()), `"`)
	twice, err := json.Marshal(escapedForm)
	if err != nil {
		t.Fatal(err)
	}
	spelling := strings.Trim(string(twice), `"`)
	if spelling == strings.Trim(strconv.Quote(escapedForm), `"`) {
		t.Fatal("the test spelling must differ from strconv.Quote's, or it pins nothing")
	}
	set := newSecretSet()
	set.Add(secret)
	if got := set.Redact("x " + spelling + " y"); strings.Contains(got, "quoted-secret") {
		t.Fatalf("the spelling %q leaked: %q", spelling, got)
	}
}

// An interactive or piped session has no redactor, so a short password must not print the
// warning that only a one-shot run owns.
func TestNilSecretSetNeverWarns(t *testing.T) {
	var set *secretSet
	var warned bytes.Buffer
	set.AddCredential(&warned, "login password", "short")
	if warned.Len() != 0 {
		t.Fatalf("a nil set warned: %q", warned.String())
	}
}
