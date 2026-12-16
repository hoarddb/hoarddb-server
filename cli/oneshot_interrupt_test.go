package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
)

// blockingDatabases is a RingAPI whose ShowDatabases blocks until released; any other call panics on
// the nil embedded interface, which a test of three "show databases" statements never makes.
type blockingDatabases struct {
	RingAPI
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (b *blockingDatabases) ShowDatabases(context.Context, ring.PageRequest) (ring.DatabasePage, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
		<-b.release
	}
	return ring.DatabasePage{}, nil
}

func threeShowStatements() ([]Statement, []statement) {
	var parsed []Statement
	var texts []statement
	for i := 1; i <= 3; i++ {
		st, err := Parse("show databases", "")
		if err != nil {
			panic(err)
		}
		parsed = append(parsed, st)
		texts = append(texts, statement{Index: i, Origin: "-c", Text: "show databases"})
	}
	return parsed, texts
}

func decodeInterruptObjects(t *testing.T, out string) []map[string]any {
	t.Helper()
	var objects []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		var object map[string]any
		if err := json.Unmarshal([]byte(line), &object); err != nil {
			t.Fatalf("not a JSON object: %q: %v", line, err)
		}
		objects = append(objects, object)
	}
	return objects
}

// TestInterruptIsCooperative (T23): a signal while statement 1 is in flight lets it finish with its
// true outcome, statements 2 and 3 never run, one index 0 INTERRUPTED object follows, exit 4.
func TestInterruptIsCooperative(t *testing.T) {
	api := &blockingDatabases{started: make(chan struct{}), release: make(chan struct{})}
	session := NewRingSession(api)
	parsed, statements := threeShowStatements()
	var out, errOut bytes.Buffer
	signals := make(chan os.Signal, 2)
	exitCalled := atomic.Bool{}
	inv := Invocation{Stdout: &out, Stderr: &errOut, Signals: signals, Exit: func(int) { exitCalled.Store(true) }}
	flags := &globalFlags{json: true, secrets: newSecretSet()}
	result := make(chan int, 1)
	began := time.Now()
	seen := make(chan struct{})
	job := oneShotJob{inv: inv, flags: flags, session: session, parsed: parsed, statements: statements, interruptSeen: func() { close(seen) }}
	go func() { result <- runOneShotStatements(context.Background(), job) }()
	<-api.started
	signals <- os.Interrupt
	<-seen // the flag is set; the statement is still in flight
	close(api.release)
	var code int
	select {
	case code = <-result:
	case <-time.After(10 * time.Second):
		t.Fatal("the run did not end")
	}
	if code != ExitInterrupted {
		t.Fatalf("exit %d, want %d", code, ExitInterrupted)
	}
	if time.Since(began) > 10*time.Second || exitCalled.Load() {
		t.Fatalf("took %v or called Exit", time.Since(began))
	}
	if got := api.calls.Load(); got != 1 {
		t.Fatalf("%d statements ran, want 1", got)
	}
	objects := decodeInterruptObjects(t, out.String())
	if len(objects) != 2 {
		t.Fatalf("want statement 1 and one interrupt object, got %q", out.String())
	}
	if objects[0]["index"] != float64(1) || objects[0]["ok"] != true {
		t.Fatalf("statement 1 lost its true outcome: %v", objects[0])
	}
	if objects[1]["index"] != float64(0) || !strings.Contains(out.String(), "INTERRUPTED") {
		t.Fatalf("want one index 0 INTERRUPTED object: %v", objects[1])
	}
	if !strings.Contains(errOut.String(), "interrupted after 1 of 3") {
		t.Fatalf("stderr %q", errOut.String())
	}
}

// TestInterruptTextModeWritesOneStderrLine: text mode stops with one stderr line and no stdout object.
func TestInterruptTextModeWritesOneStderrLine(t *testing.T) {
	api := &blockingDatabases{started: make(chan struct{}), release: make(chan struct{})}
	parsed, statements := threeShowStatements()
	var out, errOut bytes.Buffer
	signals := make(chan os.Signal, 2)
	inv := Invocation{Stdout: &out, Stderr: &errOut, Signals: signals}
	result := make(chan int, 1)
	seen := make(chan struct{})
	job := oneShotJob{inv: inv, flags: &globalFlags{secrets: newSecretSet()}, session: NewRingSession(api), parsed: parsed, statements: statements,
		interruptSeen: func() { close(seen) }}
	go func() { result <- runOneShotStatements(context.Background(), job) }()
	<-api.started
	signals <- os.Interrupt
	<-seen
	close(api.release)
	if code := <-result; code != ExitInterrupted {
		t.Fatalf("exit %d", code)
	}
	if strings.Count(errOut.String(), "interrupted after 1 of 3 statements") != 1 || strings.Contains(out.String(), "INTERRUPTED") {
		t.Fatalf("stderr %q stdout %q", errOut.String(), out.String())
	}
}

// TestSecondSignalExitsAtOnce: the second signal prints one line and calls Exit(4) while the
// statement is still blocked; it does not wait for the statement and writes nothing to stdout.
func TestSecondSignalExitsAtOnce(t *testing.T) {
	api := &blockingDatabases{started: make(chan struct{}), release: make(chan struct{})}
	defer close(api.release)
	parsed, statements := threeShowStatements()
	var out, errOut syncBuffer
	signals := make(chan os.Signal, 2)
	exited := make(chan int, 1)
	inv := Invocation{Stdout: &out, Stderr: &errOut, Signals: signals, Exit: func(code int) { exited <- code }}
	job := oneShotJob{inv: inv, flags: &globalFlags{json: true, secrets: newSecretSet()}, session: NewRingSession(api), parsed: parsed, statements: statements}
	go runOneShotStatements(context.Background(), job)
	<-api.started
	signals <- os.Interrupt
	signals <- os.Interrupt
	select {
	case code := <-exited:
		if code != ExitInterrupted {
			t.Fatalf("Exit(%d), want %d", code, ExitInterrupted)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the second signal did not call Exit")
	}
	if strings.Count(errOut.String(), "\n") != 1 || out.String() != "" {
		t.Fatalf("stderr %q stdout %q", errOut.String(), out.String())
	}
}

// TestInterruptWatcherIsJoined: stop returns only after the goroutine has ended, so a signal sent
// afterwards changes nothing and no goroutine outlives the run.
func TestInterruptWatcherIsJoined(t *testing.T) {
	signals := make(chan os.Signal, 2)
	flag, stop := watchOneShotInterrupts(Invocation{Stderr: &bytes.Buffer{}}, signals, nil)
	stop()
	buffer := make([]byte, 1<<16)
	if strings.Contains(string(buffer[:runtime.Stack(buffer, true)]), "watchOneShotInterrupts.func1") {
		t.Fatal("stop returned while the watcher goroutine was still running")
	}
	signals <- os.Interrupt
	time.Sleep(20 * time.Millisecond)
	if flag.Load() {
		t.Fatal("the watcher kept running after stop")
	}
}

// TestOneShotRegistersItsOwnSignals: with no Signals channel the one-shot path registers for SIGINT,
// and releases the registration; the process is not killed by the signal while registered.
func TestOneShotRegistersItsOwnSignals(t *testing.T) {
	channel, release := oneShotSignals(Invocation{})
	defer release()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case <-channel:
	case <-time.After(5 * time.Second):
		t.Fatal("SIGINT was not delivered to the one-shot channel")
	}
}

// TestOnlyTheOneShotPathRegistersSignals: the REPL and piped mode keep the default disposition, so
// ProcessInvocation carries no channel and only oneshot.go registers one for the invocation.
func TestOnlyTheOneShotPathRegistersSignals(t *testing.T) {
	if ProcessInvocation().Signals != nil {
		t.Fatal("ProcessInvocation registered signals; Ctrl-C would stop working in the REPL")
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "oneshot.go" {
			continue
		}
		source, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(source), "oneShotSignals(") {
			t.Errorf("%s uses the one-shot signal registration", name)
		}
	}
}

// TestSecondSignalWithoutExitSeamDoesNotPanic: an Invocation with a nil Exit takes a second signal
// without calling a nil function.
func TestSecondSignalWithoutExitSeamDoesNotPanic(t *testing.T) {
	signals := make(chan os.Signal, 2)
	var errOut syncBuffer
	_, stop := watchOneShotInterrupts(Invocation{Stderr: &errOut}, signals, nil)
	signals <- os.Interrupt
	signals <- os.Interrupt
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(errOut.String(), "interrupted again") {
		if time.Now().After(deadline) {
			t.Fatal("the second signal printed nothing")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
}

// TestOneShotReleasesItsSignals: after release, a SIGINT no longer reaches the one-shot channel, so
// the default disposition returns for the rest of the process.
func TestOneShotReleasesItsSignals(t *testing.T) {
	bystander := make(chan os.Signal, 1)
	signal.Notify(bystander, os.Interrupt)
	defer signal.Stop(bystander)
	channel, release := oneShotSignals(Invocation{})
	release()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case <-bystander:
	case <-time.After(5 * time.Second):
		t.Fatal("the bystander never saw SIGINT")
	}
	select {
	case <-channel:
		t.Fatal("a released one-shot channel still receives SIGINT")
	case <-time.After(200 * time.Millisecond):
	}
}
