package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// gatedTransport answers frames only when the test lets them through, and records how many were
// in flight at once. A frame is named by the ordinal of its first document.
type gatedTransport struct {
	mu       sync.Mutex
	inFlight int
	peak     int
	started  []int64
	repeated map[string]bool
	gate     map[int64]chan struct{}
	failFrom int64
}

func newGatedTransport() *gatedTransport {
	return &gatedTransport{gate: map[int64]chan struct{}{}, repeated: map[string]bool{}}
}

// hold makes the frame whose first document has this ordinal wait until release.
func (g *gatedTransport) hold(first int64) chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gate[first] = make(chan struct{})
	return g.gate[first]
}

func (g *gatedTransport) Upserts(_ context.Context, _, _ string, docs []ringIngestDoc, _ *ringFrame) ([]ringDocAnswer, error) {
	first := docs[0].Ordinal
	g.mu.Lock()
	g.inFlight++
	g.peak = max(g.peak, g.inFlight)
	g.started = append(g.started, first)
	wait := g.gate[first]
	g.mu.Unlock()
	if wait != nil {
		<-wait
	}
	g.mu.Lock()
	g.inFlight--
	g.mu.Unlock()
	if g.failFrom != 0 && first == g.failFrom {
		return nil, &ring.Error{Code: ringwire.CodePermissionDenied, Message: "this login may not write to the bucket"}
	}
	return appliedAnswers(len(docs)), nil
}

func (g *gatedTransport) close() error { return nil }

func parallelSender(transport ringBatchTransport, parallel, perFrame int) *ringBatchSender {
	return &ringBatchSender{
		database: "app", bucket: "users", transport: transport, maxDocuments: perFrame, maxBytes: 2 << 20,
		pause: func(context.Context, int) error { return nil }, now: time.Now, parallel: parallel,
	}
}

// waitUntil polls until condition holds, so a test does not depend on goroutine timing. A timeout
// is reported with Errorf and returns, never Fatalf: it also runs in helper goroutines, where
// Fatalf would only end that goroutine and leave the gates it should open closed.
func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Errorf("timed out waiting for %s", what)
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// TestFramesInFlightAreBoundedByParallel: with --parallel 3, three frames are in flight at once
// and never a fourth, however many are queued, and every document is counted.
func TestFramesInFlightAreBoundedByParallel(t *testing.T) {
	transport := newGatedTransport()
	release := []chan struct{}{transport.hold(1), transport.hold(3), transport.hold(5), transport.hold(7)}
	sender := parallelSender(transport, 3, 2)
	done := make(chan error, 1)
	go func() {
		for _, doc := range numberedDocs(10) {
			if _, err := sender.add(context.Background(), doc); err != nil {
				done <- err
				return
			}
		}
		_, err := sender.flush(context.Background())
		done <- err
	}()
	waitUntil(t, "three frames in flight", func() bool {
		transport.mu.Lock()
		defer transport.mu.Unlock()
		return transport.inFlight == 3
	})
	time.Sleep(50 * time.Millisecond)
	transport.mu.Lock()
	if transport.peak != 3 || len(transport.started) != 3 {
		t.Errorf("peak %d in flight and %d frames started while three are held; want 3 and 3", transport.peak, len(transport.started))
	}
	transport.mu.Unlock()
	for _, gate := range release {
		close(gate)
	}
	if err := <-done; err != nil {
		t.Fatalf("send: %v", err)
	}
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if transport.peak > 3 {
		t.Errorf("peak %d frames in flight, want at most 3", transport.peak)
	}
	if sender.stats.Applied != 10 {
		t.Errorf("applied %d documents, want 10", sender.stats.Applied)
	}
}

// TestFramesAnsweredOutOfOrderAreAllCounted: a later frame is answered while an earlier one is
// still held, and a document the ring refuses keeps its own place in the file.
func TestFramesAnsweredOutOfOrderAreAllCounted(t *testing.T) {
	transport := newGatedTransport()
	first := transport.hold(1)
	sender := parallelSender(transport, 4, 2)
	var failures []ringDocFailure
	for _, doc := range numberedDocs(6) {
		refused, err := sender.add(context.Background(), doc)
		if err != nil {
			t.Fatal(err)
		}
		failures = append(failures, refused...)
	}
	waitUntil(t, "the later frames answered while frame 1 is held", func() bool {
		transport.mu.Lock()
		defer transport.mu.Unlock()
		return len(transport.started) == 2
	})
	close(first)
	rest, err := sender.flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	failures = append(failures, rest...)
	if sender.stats.Applied != 6 || len(failures) != 0 {
		t.Errorf("applied %d with failures %v; want 6 and none whatever the order of the answers", sender.stats.Applied, failures)
	}
}

// TestAFailedFrameStopsTheRestAndTheSummarySaysWhatWasApplied: frame 5 is refused as a whole while
// frames 1 and 3 are in flight. No frame starts after it, the two in flight finish and are
// counted, and the error says how many others were in flight.
func TestAFailedFrameStopsTheRestAndTheSummarySaysWhatWasApplied(t *testing.T) {
	transport := newGatedTransport()
	transport.failFrom = 5
	gateOne, gateThree := transport.hold(1), transport.hold(3)
	sender := parallelSender(transport, 3, 2)
	go func() {
		waitUntil(t, "frame 5 to fail while 1 and 3 are held", func() bool {
			transport.mu.Lock()
			defer transport.mu.Unlock()
			return len(transport.started) == 3 && transport.inFlight == 2
		})
		time.Sleep(20 * time.Millisecond)
		close(gateOne)
		close(gateThree)
	}()
	var sendErr error
	for _, doc := range numberedDocs(14) {
		if _, sendErr = sender.add(context.Background(), doc); sendErr != nil {
			break
		}
	}
	if sendErr == nil {
		_, sendErr = sender.flush(context.Background())
	}
	var inFlight *ringInFlightError
	if !errors.As(sendErr, &inFlight) || inFlight.Others != 2 {
		t.Fatalf("error %v, want a whole-frame failure that says 2 other frames were in flight", sendErr)
	}
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.started) != 3 {
		t.Errorf("%d frames started (%v), want 3: nothing starts after a frame fails", len(transport.started), transport.started)
	}
	if sender.stats.Applied != 4 {
		t.Errorf("applied %d documents, want 4 (frames 1 and 3 finished and counted, frame 5 failed)", sender.stats.Applied)
	}
	note := inFlightNote(sendErr)
	if !strings.Contains(note, "2 other requests were in flight") || !strings.Contains(note, "written count") {
		t.Errorf("the stop note is %q, want it to say two other requests finished and are in the written count", note)
	}
}

// TestAFrameThatRepeatsAnIDWaitsForTheFramesInFlight: two writes of one _id never overtake each
// other, so a file that repeats an id still ends with its last one.
func TestAFrameThatRepeatsAnIDWaitsForTheFramesInFlight(t *testing.T) {
	transport := newGatedTransport()
	gate := transport.hold(1)
	sender := parallelSender(transport, 4, 2)
	docs := numberedDocs(4)
	docs[2].ID = docs[0].ID // frame 2 (documents 3 and 4) repeats the id of document 1
	go func() {
		waitUntil(t, "frame 1 started", func() bool {
			transport.mu.Lock()
			defer transport.mu.Unlock()
			return len(transport.started) == 1
		})
		time.Sleep(50 * time.Millisecond)
		transport.mu.Lock()
		if len(transport.started) != 1 {
			t.Errorf("frame 2 started (%v) while frame 1, which holds the same _id, was still in flight", transport.started)
		}
		transport.mu.Unlock()
		close(gate)
	}()
	for _, doc := range docs {
		if _, err := sender.add(context.Background(), doc); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sender.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sender.stats.Applied != 4 {
		t.Errorf("applied %d, want 4", sender.stats.Applied)
	}
}

// TestParallelIsValidatedWithAnExample: --parallel outside 1 to 16 is a usage error that shows
// a value that works.
func TestParallelIsValidatedWithAnExample(t *testing.T) {
	for _, value := range []int{0, 17, -1} {
		flags := &ringIngestFlags{into: "app.users", input: "users.bson", onError: "stop", batch: 100, parallel: value}
		_, _, err := flags.validate()
		var usage *ingestUsageError
		if !errors.As(err, &usage) || !strings.Contains(usage.Message, "Example: --parallel 4") {
			t.Errorf("--parallel %d gave %v, want a usage error with an example", value, err)
		}
	}
}

// heldFirstFrameTransport holds the frame that starts at document 1 until released, answers the
// others at once, and counts the documents it answered, so a test can compare what was applied
// with what the run counted.
type heldFirstFrameTransport struct {
	mu       sync.Mutex
	release  chan struct{}
	finished bool
	inFlight int
	answered int64
	refuse   int64
}

func (h *heldFirstFrameTransport) Upserts(_ context.Context, _, _ string, docs []ringIngestDoc, _ *ringFrame) ([]ringDocAnswer, error) {
	first := docs[0].Ordinal
	h.mu.Lock()
	h.inFlight++
	h.mu.Unlock()
	if first == 1 {
		<-h.release
	}
	answers := make([]ringDocAnswer, len(docs))
	if first == h.refuse {
		answers[0].Err = &ring.Error{Code: ringwire.CodeFieldType, Message: "bad field"}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inFlight--
	if first == 1 {
		h.finished = true
	}
	for _, answer := range answers {
		if answer.Err == nil {
			h.answered++
		}
	}
	return answers, nil
}

func (h *heldFirstFrameTransport) close() error { return nil }

// runWriteWithAHeldFrame runs pass 2 over a 40-document file that mutate may change after pass 1
// read it, with parallel 4 and frames of two documents, and frame 1 held for 150 ms. It returns
// the outcome once write has returned and the sender's and transport's state at that moment.
func runWriteWithAHeldFrame(t *testing.T, refuse int64, mutate func(path string)) (outcome ringIngestOutcome, sender *ringBatchSender, transport *heldFirstFrameTransport, inFlightAtReturn int, firstDone bool) {
	t.Helper()
	path := manyDocumentsFile(t, 40)
	flags, err := parseRingIngestArgs([]string{path, "--into", "app.users"}, ringIngestEnv{stdout: io.Discard, stderr: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	input, err := openRingIngestInput(flags)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	run := &ringIngestRun{env: ringIngestEnv{stdout: io.Discard, stderr: &out}, out: &out, flags: flags, input: input, database: "app", bucket: "users", started: time.Now()}
	ctx := context.Background()
	scan, err := scanFile(input.open(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(path)
	}
	transport = &heldFirstFrameTransport{release: make(chan struct{}), refuse: refuse}
	sender = parallelSender(transport, 4, 2)
	go func() { time.Sleep(150 * time.Millisecond); close(transport.release) }()
	outcome = run.write(ctx, scan, sender)
	transport.mu.Lock()
	defer transport.mu.Unlock()
	return outcome, sender, transport, transport.inFlight, transport.finished
}

// requireDrained is the invariant every way out of write keeps: no frame is in flight, and what
// the run counts as written is exactly what the ring answered.
func requireDrained(t *testing.T, outcome ringIngestOutcome, transport *heldFirstFrameTransport, inFlight int, firstDone bool) {
	t.Helper()
	if inFlight != 0 || !firstDone {
		t.Errorf("write returned with %d frames in flight and the held frame finished = %v; want none in flight", inFlight, firstDone)
	}
	transport.mu.Lock()
	answered := transport.answered
	transport.mu.Unlock()
	if written := outcome.stats.Applied + outcome.stats.Deduped; written != answered {
		t.Errorf("the run counts %d documents written, the ring answered %d", written, answered)
	}
}

// TestWriteDrainsFramesWhenARefusalStopsTheRun: with --on-error stop (the default) a refused
// document stops the run while an earlier frame is still in flight. That frame is waited for and
// counted before write returns, so the summary's "documents before it were loaded" is true, the
// counters are read without a race and the client is not closed under it.
func TestWriteDrainsFramesWhenARefusalStopsTheRun(t *testing.T) {
	outcome, _, transport, inFlight, firstDone := runWriteWithAHeldFrame(t, 3, nil)
	if outcome.stopped == "" {
		t.Fatal("the run did not stop on the refused document")
	}
	requireDrained(t, outcome, transport, inFlight, firstDone)
}

// TestWriteDrainsFramesWhenTheFileChangesUnderTheRun: pass 2 meets a document with no _id, then
// a file cut short, after pass 1 accepted the file. Both stop the run with a frame in flight.
func TestWriteDrainsFramesWhenTheFileChangesUnderTheRun(t *testing.T) {
	cases := map[string]func(path string){
		"a missing _id": func(path string) {
			documents := make([]bson.D, 40)
			for index := range documents {
				documents[index] = bson.D{{Key: "_id", Value: fmt.Sprintf("d%05d", index)}, {Key: "n", Value: int32(index)}}
			}
			documents[25] = bson.D{{Key: "n", Value: int32(25)}}
			replacement := writeBSONFile(t, "changed.bson", documents...)
			bytes, err := os.ReadFile(replacement)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, bytes, 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"a read error": func(path string) {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, info.Size()*3/4+3); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			outcome, _, transport, inFlight, firstDone := runWriteWithAHeldFrame(t, 0, mutate)
			if outcome.stopped == "" {
				t.Fatal("the run did not stop")
			}
			requireDrained(t, outcome, transport, inFlight, firstDone)
		})
	}
}

// TestStopNoteSaysHowManyOtherFramesAlsoFailed: a second whole-frame failure is not lost.
func TestStopNoteSaysHowManyOtherFramesAlsoFailed(t *testing.T) {
	err := &ringInFlightError{cause: errors.New("first"), Others: 3, AlsoFailed: 1}
	note := inFlightNote(err)
	if !strings.Contains(note, "3 other requests were in flight") || !strings.Contains(note, "1 of them also failed") {
		t.Errorf("the stop note is %q, want the others and the one that also failed", note)
	}
}
