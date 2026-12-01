package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

// The driver's own texts for a write whose outcome is unknown (ring/lone.go unknownWriteError and
// ring/link.go, v0.1.3). They are copied here because the driver exports no way to build them.
const (
	driverUnknownWriteText = "ring: the connection to a:1 ended. The write was sent, so the server may or may not have applied it (request id 0a0b). " +
		"To retry it safely, pass WithRequestID(0a0b)"
	driverNoAnswerText = "ring: no answer to RING_KEYED (request id 0a0b) before the deadline, so the server may or may not have applied it. " +
		"To retry a write safely, pass WithRequestID(0a0b): context deadline exceeded"
	driverStallText = "ring: a:1 took no bytes for 10s, so the connection was ended (a TLS connection cannot continue after a write that timed out). " +
		"The server is overloaded or the network is stalled: send fewer requests at once, or raise Options.PoolSize"
)

// TestSessionFailureNamesTheFingerprintFlagOnAPinMismatch: a routed call that dials another member
// and meets a key it does not pin says what -fingerprint to pass, not the driver's Options text.
func TestSessionFailureNamesTheFingerprintFlagOnAPinMismatch(t *testing.T) {
	mismatch := &trust.MismatchError{Address: "b:7433", Pinned: "SHA256:aa", Pins: []string{"SHA256:aa"}, Presented: "SHA256:bb"}
	failed := ringFailure(fmt.Errorf("ring: connecting to b:7433: %w", mismatch))
	if failed.Exit != ExitConnect {
		t.Errorf("a pin mismatch exits %d, want ExitConnect (%d)", failed.Exit, ExitConnect)
	}
	for _, want := range []string{"SHA256:bb", "SHA256:aa", "-fingerprint", "b:7433"} {
		if !strings.Contains(failed.Message, want) {
			t.Errorf("the mismatch text lacks %q: %q", want, failed.Message)
		}
	}
	if strings.Contains(failed.Message, "Options") {
		t.Errorf("the mismatch text names a Go option: %q", failed.Message)
	}
}

// TestSessionFailureSpeaksCLIForDriverAdvice: no statement error names a Go API; an error must name the fix a user can run.
func TestSessionFailureSpeaksCLIForDriverAdvice(t *testing.T) {
	cases := map[string]string{
		"unknown write": driverUnknownWriteText,
		"no answer":     driverNoAnswerText,
		"write stall":   driverStallText,
		"connection cap": "ring: a:1 refused this connection (too many connections): 3 open. " + driverCapFixPrefix +
			" (a Client opens up to 8 connections to each member by default), share one Client, " + driverCapFixTail + " (tcp.max_conns_per_ip) on the server",
		"bad pin":    "ring: Options.Fingerprints[1]: not a fingerprint",
		"login":      `ring: a:1 rejected the login of user "root": wrong user or password` + driverLoginFixMarker + " or use Options.User",
		"ringclient": "ringclient: ringclient: something failed",
	}
	for name, text := range cases {
		message := ringFailure(errors.New(text)).Message
		for _, banned := range []string{"Options", "WithRequestID", "PoolSize", "ring: ", "ringclient: "} {
			if strings.Contains(message, banned) {
				t.Errorf("%s: the message names %q: %q", name, banned, message)
			}
		}
	}
}

// TestUnknownWriteTextSaysToReadTheDocumentBack: the advice is a statement this CLI parses, and it
// comes with the exit code that tells a script the write may have happened.
func TestUnknownWriteTextSaysToReadTheDocumentBack(t *testing.T) {
	for _, text := range []string{driverUnknownWriteText, driverNoAnswerText} {
		failed := ringFailure(errors.New(text))
		if !strings.Contains(failed.Message, "may or may not have applied it") || !strings.Contains(failed.Message, `'db.<bucket>["<id>"].get()'`) {
			t.Errorf("the message does not tell the user to read the document back: %q", failed.Message)
		}
	}
}

// TestUnknownOutcomeWriteExitsUnavailable: a write ended by a retired link (a member left) is not
// a context error or a net.Error, and must still exit 8, not 2, which would tell a script to resend.
func TestUnknownOutcomeWriteExitsUnavailable(t *testing.T) {
	for _, text := range []string{driverUnknownWriteText, driverNoAnswerText} {
		if exit := ringFailure(errors.New(text)).Exit; exit != ExitUnavailable {
			t.Errorf("exit %d for %q, want ExitUnavailable (%d)", exit, text, ExitUnavailable)
		}
	}
	if exit := ringFailure(errors.New("ring: Database \"x\" not found")).Exit; exit != ExitRefused {
		t.Errorf("an ordinary refusal exits %d, want ExitRefused", exit)
	}
}

// TestFingerprintsAreDeduplicated: the first pin is not repeated in the list, and a pin given twice
// counts once, so the driver's mismatch lists each key once.
func TestFingerprintsAreDeduplicated(t *testing.T) {
	first, all := ringFingerprints([]string{"SHA256:aa", "SHA256:bb", "SHA256:aa", "SHA256:bb"})
	if first != "SHA256:aa" {
		t.Errorf("first is %q", first)
	}
	pins := append([]string{first}, all...)
	if strings.Join(pins, ",") != "SHA256:aa,SHA256:bb" {
		t.Errorf("the pins the driver sees are %v, want each once", pins)
	}
	if first, all := ringFingerprints([]string{"SHA256:aa"}); first != "SHA256:aa" || len(all) != 0 {
		t.Errorf("one pin gives %q and %v", first, all)
	}
}

// TestMismatchTextListsEachPinOnce: against a live server, a wrong pin given twice appears once.
func TestMismatchTextListsEachPinOnce(t *testing.T) {
	addr := u52LiveServer(t)
	wrong := "SHA256:" + strings.Repeat("00", 32)
	var stderr, notice bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	flags := &globalFlags{fingerprints: fingerprintFlag([]string{wrong, wrong})}
	client, _, _, exit := dialDriverSession(ctx, &stderr, &notice, flags,
		[]CLIOption{WithAddress(addr), WithCredentials("root", "live-test-password")})
	if client != nil || exit != ExitConnect {
		t.Fatalf("a wrong pin: exit %d", exit)
	}
	if got := strings.Count(stderr.String(), wrong); got != 1 {
		t.Errorf("the pin is listed %d times: %q", got, stderr.String())
	}
}

// TestUsersLinkDialFailureSpeaksCLIAndExitsConnect: a user statement whose second connection
// cannot be made names no inner "ringclient: " prefix and exits 6.
func TestUsersLinkDialFailureSpeaksCLIAndExitsConnect(t *testing.T) {
	flags := &globalFlags{insecure: true}
	link := usersLinkFor(&bytes.Buffer{}, flags, []CLIOption{WithAddress("localhost:1"), WithCredentials("root", "x")})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := link.get(ctx)
	if err == nil {
		t.Fatal("the dial of a closed port succeeded")
	}
	failed := ringFailure(err)
	if strings.Contains(failed.Message, "ringclient: ") || failed.Exit != ExitConnect {
		t.Errorf("exit %d, message %q; want ExitConnect and no ringclient prefix", failed.Exit, failed.Message)
	}
}

// TestUsersLinkRefusedLoginExitsAuth: a wrong password on the users link is exit 7.
func TestUsersLinkRefusedLoginExitsAuth(t *testing.T) {
	addr := u52LiveServer(t)
	flags := &globalFlags{insecure: true}
	link := usersLinkFor(&bytes.Buffer{}, flags, []CLIOption{WithAddress(addr), WithCredentials("root", "not-the-password")})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := link.get(ctx)
	if err == nil {
		t.Fatal("a wrong password dialled")
	}
	failed := ringFailure(err)
	if failed.Exit != ExitAuth || strings.Contains(failed.Message, "ringclient: ") || strings.Contains(failed.Message, "Options") {
		t.Errorf("exit %d, message %q; want ExitAuth and CLI wording", failed.Exit, failed.Message)
	}
}

// keepDefaultLogger restores the slog default after a test that replaces it.
func keepDefaultLogger(t *testing.T) {
	t.Helper()
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
}

// TestDriverLogKeepsTheCommandsLogLevel: after a driver dial, Info and Debug records of any other
// logger stay filtered as before, and -debug still prints them.
func TestDriverLogKeepsTheCommandsLogLevel(t *testing.T) {
	keepDefaultLogger(t)
	for _, debug := range []bool{false, true} {
		var logged, stderr bytes.Buffer
		slog.SetDefault(slog.New(clientLogHandler(&logged, debug)))
		installDriverLog(t.Context(), &stderr, "entry:7433")
		slog.Info("an info record")
		slog.Debug("a debug record")
		slog.Warn("a warning record")
		got := logged.String()
		if debug != (strings.Contains(got, "an info record") && strings.Contains(got, "a debug record")) {
			t.Errorf("debug=%v: info and debug records printed wrongly: %q", debug, got)
		}
		if strings.Count(got, "a warning record") != 1 {
			t.Errorf("debug=%v: the warning printed %d times: %q", debug, strings.Count(got, "a warning record"), got)
		}
		if stderr.Len() != 0 {
			t.Errorf("debug=%v: another logger's records reached the driver's stderr: %q", debug, stderr.String())
		}
	}
}

// TestDriverLogDoesNotWrapTwice: a second dial leaves one filter, so a record prints once.
func TestDriverLogDoesNotWrapTwice(t *testing.T) {
	keepDefaultLogger(t)
	var logged, stderr bytes.Buffer
	slog.SetDefault(slog.New(clientLogHandler(&logged, false)))
	installDriverLog(t.Context(), &stderr, "entry:7433")
	installDriverLog(t.Context(), &stderr, "entry:7433")
	slog.Warn("a warning record")
	slog.Warn(driverCapMessage, "address", "a:1", "open", 2)
	if strings.Count(logged.String(), "a warning record") != 1 {
		t.Errorf("the warning printed %q", logged.String())
	}
	if strings.Count(stderr.String(), "admits no more connections") != 1 || strings.Contains(logged.String(), "admits") {
		t.Errorf("the cap record printed %q to stderr and %q to the log", stderr.String(), logged.String())
	}
}

// TestDriverLogWritesNothingAfterTheCommandEnds: the writer is released with the command's context,
// so a late record cannot reach a finished command's stderr.
func TestDriverLogWritesNothingAfterTheCommandEnds(t *testing.T) {
	keepDefaultLogger(t)
	var logged, stderr bytes.Buffer
	slog.SetDefault(slog.New(clientLogHandler(&logged, false)))
	ctx, end := context.WithCancel(t.Context())
	installDriverLog(ctx, &stderr, "entry:7433")
	end()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		slog.Warn(driverCapMessage, "address", "a:1", "open", 2)
		if driverLogTargetPointer.Load() == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	stderr.Reset()
	slog.Warn(driverCapMessage, "address", "a:1", "open", 2)
	if stderr.Len() != 0 {
		t.Errorf("a late record reached the finished command: %q", stderr.String())
	}
}

// TestDriverLogHandlerHasNoRace: dials and records from many goroutines, under -race.
func TestDriverLogHandlerHasNoRace(t *testing.T) {
	keepDefaultLogger(t)
	var logged bytes.Buffer
	slog.SetDefault(slog.New(clientLogHandler(&syncWriter{w: &logged}, false)))
	var wait sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var stderr bytes.Buffer
			for round := 0; round < 50; round++ {
				installDriverLog(t.Context(), &syncWriter{w: &stderr}, "entry:7433")
				slog.Warn(driverUntrustedMessage, "member", "m", "address", "a:1")
				slog.Warn("another warning")
			}
		}()
	}
	wait.Wait()
}

// syncWriter serialises writes for the race test.
type syncWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (writer *syncWriter) Write(data []byte) (int, error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	return writer.w.Write(data)
}
