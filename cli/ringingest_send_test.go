package cli

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// recordedFrame is one frame a stub transport was asked to send.
type recordedFrame struct {
	id   *ringFrame
	docs []ringIngestDoc
}

// stubBatchTransport answers frames from a script: the decide function sees the frame (and how
// many it has seen) and returns the per-document answers or an error for the whole frame.
type stubBatchTransport struct {
	frames  *[]recordedFrame
	decide  func(attempt int, frame recordedFrame) ([]ringDocAnswer, error)
	attempt *int
}

func (s *stubBatchTransport) Upserts(_ context.Context, _, _ string, docs []ringIngestDoc, id *ringFrame) ([]ringDocAnswer, error) {
	frame := recordedFrame{id: id, docs: append([]ringIngestDoc(nil), docs...)}
	*s.frames = append(*s.frames, frame)
	*s.attempt++
	return s.decide(*s.attempt, frame)
}

func (s *stubBatchTransport) close() error { return nil }

func appliedAnswers(count int) []ringDocAnswer { return make([]ringDocAnswer, count) }

// scriptedSender builds a sender over a stub transport.
func scriptedSender(decide func(attempt int, frame recordedFrame) ([]ringDocAnswer, error)) (*ringBatchSender, *[]recordedFrame) {
	frames := []recordedFrame{}
	attempts := 0
	transport := &stubBatchTransport{frames: &frames, decide: decide, attempt: &attempts}
	// The clock moves only when the sender pauses, by the pause it asked for, so a wait bound is
	// reached by counting resends, not by sleeping.
	clock := time.Unix(0, 0)
	sender := &ringBatchSender{
		database: "app", bucket: "users", transport: transport, maxDocuments: 100, maxBytes: 2 << 20,
		pause: func(_ context.Context, attempt int) error {
			clock = clock.Add(min(time.Duration(attempt)*200*time.Millisecond, ringMaxPause))
			return nil
		},
		now: func() time.Time { return clock },
	}
	return sender, &frames
}

func numberedDocs(count int) []ringIngestDoc {
	docs := make([]ringIngestDoc, count)
	for i := range docs {
		docs[i] = ringIngestDoc{Ordinal: int64(i + 1), ID: fmt.Sprintf("id%d", i), Fields: ring.Doc{"n": int32(i)}, Bytes: 64}
	}
	return docs
}

// TestResendRebuildsAnIdenticalBatch: the frame sent after a lost connection holds the same
// documents in the same order under the same request id, because the owner refuses a request
// id that comes back with different content.
func TestResendRebuildsAnIdenticalBatch(t *testing.T) {
	sentinel := errors.New("ring: the connection to the ring ended")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
	sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		if attempt == 1 {
			return nil, sentinel
		}
		return appliedAnswers(len(frame.docs)), nil
	})
	docs := numberedDocs(5)
	failures, err := sender.sendFrame(context.Background(), docs)
	if err != nil || len(failures) != 0 {
		t.Fatalf("sendFrame: failures %v, error %v; want none", failures, err)
	}
	if len(*frames) != 2 {
		t.Fatalf("%d frames, want 2", len(*frames))
	}
	first, second := (*frames)[0], (*frames)[1]
	if first.id != second.id {
		t.Errorf("the resend used Batch %p, the first send used %p; they must match", second.id, first.id)
	}
	if !reflect.DeepEqual(first.docs, second.docs) {
		t.Errorf("the resend holds different documents than the first send:\n first %+v\nsecond %+v", first.docs, second.docs)
	}
}

// TestResendGivesUpAfterThreeResendsAsOutcomeUnknown: four failed attempts in all, then the
// run is told the outcome is unknown, which is exit 8.
func TestResendGivesUpAfterThreeResendsAsOutcomeUnknown(t *testing.T) {
	sentinel := errors.New("ring: the connection to the ring ended")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
	sender, frames := scriptedSender(func(int, recordedFrame) ([]ringDocAnswer, error) {
		return nil, sentinel
	})
	_, err := sender.sendFrame(context.Background(), numberedDocs(3))
	var unknown *ringOutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatalf("sendFrame: error %v, want *ringOutcomeUnknownError", err)
	}
	if len(*frames) != 4 {
		t.Errorf("%d attempts, want 4 (the send and three resends)", len(*frames))
	}
	if unknown.Documents != 3 || unknown.FirstOrdinal != 1 || unknown.LastOrdinal != 3 {
		t.Errorf("the unknown outcome names %+v, want 3 documents, 1 to 3", unknown)
	}
}

// TestAPartialBatchReportsEachRefusedDocument: a refusal of one operation is that document's
// failure, the others are applied, and the failure names the document by its position.
func TestAPartialBatchReportsEachRefusedDocument(t *testing.T) {
	sender, _ := scriptedSender(func(_ int, frame recordedFrame) ([]ringDocAnswer, error) {
		answers := appliedAnswers(len(frame.docs))
		answers[1].Err = &ring.Error{Code: ringwire.CodeFieldType, Message: `field "age" is a string and the bucket declares int`}
		return answers, nil
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(4))
	if err != nil {
		t.Fatalf("sendFrame: %v", err)
	}
	if len(failures) != 1 || failures[0].Doc.Ordinal != 2 {
		t.Fatalf("failures %+v, want one, for document 2", failures)
	}
	if text := failures[0].text("users.bson"); !strings.Contains(text, "Document 2 of users.bson") || !strings.Contains(text, "FIELD_TYPE") || !strings.Contains(text, `"age"`) {
		t.Errorf("failure text %q should name document 2, the code and the ring's words", text)
	}
	if sender.stats.Applied != 3 {
		t.Errorf("applied = %d, want 3", sender.stats.Applied)
	}
}

// TestTransientAnswerIsResentUnderTheSameID: an operation answered with a code that clears by
// waiting (a slot that moved) is not a refusal of the document: the frame is sent again under
// the same id and the operations that were applied answer Deduped.
func TestTransientAnswerIsResentUnderTheSameID(t *testing.T) {
	sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		answers := appliedAnswers(len(frame.docs))
		if attempt == 1 {
			answers[2].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
		} else {
			for i := range answers {
				answers[i].Deduped = i != 2
			}
		}
		return answers, nil
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(4))
	if err != nil || len(failures) != 0 {
		t.Fatalf("failures %v, error %v; want none", failures, err)
	}
	if len(*frames) != 2 || (*frames)[0].id != (*frames)[1].id {
		t.Errorf("frames %d, same id %v; want 2 frames under one id (the connection is fine)", len(*frames), len(*frames) == 2 && (*frames)[0].id == (*frames)[1].id)
	}
	if sender.stats.Applied != 1 || sender.stats.Deduped != 3 {
		t.Errorf("applied %d and deduped %d, want 1 and 3", sender.stats.Applied, sender.stats.Deduped)
	}
}

// TestTooLargeBatchIsHalvedAndResent: a frame the server refuses for its size is split in two
// and each half sent on its own, and the smaller size is kept for the frames that follow.
func TestTooLargeBatchIsHalvedAndResent(t *testing.T) {
	sender, frames := scriptedSender(func(_ int, frame recordedFrame) ([]ringDocAnswer, error) {
		if len(frame.docs) > 3 {
			return nil, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: "this RING_BATCH request is 40000000 bytes, over the 32 MiB frame limit, so it was not processed. Split it into smaller requests"}
		}
		return appliedAnswers(len(frame.docs)), nil
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(8))
	if err != nil || len(failures) != 0 {
		t.Fatalf("failures %v, error %v; want none", failures, err)
	}
	if sender.stats.Applied != 8 {
		var sizes []int
		for _, frame := range *frames {
			sizes = append(sizes, len(frame.docs))
		}
		t.Errorf("frame sizes %v, applied %d; want every one of the 8 applied", sizes, sender.stats.Applied)
	}
	if sender.stats.Halvings == 0 || sender.maxDocuments >= 8 {
		t.Errorf("halvings %d and the frame limit is now %d; the limit must shrink and stay shrunk", sender.stats.Halvings, sender.maxDocuments)
	}
}

// TestOneDocumentThatIsTooLargeAloneIsItsFailure: a frame of one document cannot be halved, so
// the document is refused by position, not the run.
func TestOneDocumentThatIsTooLargeAloneIsItsFailure(t *testing.T) {
	sender, _ := scriptedSender(func(_ int, frame recordedFrame) ([]ringDocAnswer, error) {
		return nil, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: "this RING_BATCH request is 40000000 bytes, over the 32 MiB frame limit, so it was not processed"}
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(1))
	if err != nil {
		t.Fatalf("sendFrame: %v", err)
	}
	if len(failures) != 1 || !strings.Contains(failures[0].text("users.bson"), "frame limit") {
		t.Errorf("failures %+v, want the one document refused with the ring's size words", failures)
	}
}

// TestAddFlushesAtTheDocumentAndByteLimits: the sender cuts frames at --batch documents or at
// the byte budget, whichever comes first.
func TestAddFlushesAtTheDocumentAndByteLimits(t *testing.T) {
	sender, frames := scriptedSender(func(_ int, frame recordedFrame) ([]ringDocAnswer, error) {
		return appliedAnswers(len(frame.docs)), nil
	})
	sender.maxDocuments, sender.maxBytes = 3, 200
	for _, doc := range numberedDocs(7) { // 64 bytes each: three fit the byte budget exactly
		if _, err := sender.add(context.Background(), doc); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sender.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, frame := range *frames {
		sizes = append(sizes, len(frame.docs))
	}
	if !reflect.DeepEqual(sizes, []int{3, 3, 1}) {
		t.Errorf("frame sizes %v, want [3 3 1]", sizes)
	}
}

// TestResendAfterTheRealConnectionIsClosedRedialsAndDedupes is the test no stub can pass: a
// live ring applies the frame and a relay closes the connection before the reply reaches the
// client. The sender must dial again, send the same request id, receive Deduped answers, and
// leave the count where one application put it.
func TestResendAfterTheRealConnectionIsClosedRedialsAndDedupes(t *testing.T) {
	// The node listens on the wildcard address, which a member never publishes, so the driver has
	// no address of its own for it and sends every frame through the dialled (relayed) one. A
	// published address would let hoarddb-go v0.5.0 send the frame past the relay.
	serverAddr, direct := newRingDriverHostOn(t, reserveWildcardPort)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if _, err := direct.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := direct.CreateBucket(ctx, "app", "users", []ring.FieldDecl{{Name: "n", Type: "int"}, {Name: "b", Type: "string"}, {Name: "a", Type: "string"}, {Name: "c", Type: "bool"}}); err != nil {
		t.Fatal(err)
	}
	relay := newDroppingRelay(t, serverAddr)
	options := ring.Options{Addr: relay.Addr(), Login: ring.NewLogin("root", "live-test-password"), Insecure: true}
	viaRelay, err := ring.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	sender := newRingBatchSender(viaRelay, "app", "users", 100, 1)
	defer sender.close()
	// Learn the header before the reply is dropped: the first request on a connection is the
	// describe, and the relay must lose the batch's reply, not that one.
	if _, err := viaRelay.DescribeBucket(ctx, "app", "users"); err != nil {
		t.Fatal(err)
	}
	// A first batch makes the driver fetch its view of the cluster (a request of its own, in v0.5.0);
	// it is an upsert of a document the test writes again below, so the count stays 5.
	warm := viaRelay.NewBatch()
	if _, err := viaRelay.Bucket("app", "users").In(warm).Upsert(ctx, "id0", ring.Doc{"n": int32(0), "b": "bee", "a": "ay", "c": true}); err != nil {
		t.Fatal(err)
	}
	if _, err := warm.Send(ctx); err != nil {
		t.Fatal(err)
	}
	relay.DropNextReply()

	docs := numberedDocs(5)
	for i := range docs {
		docs[i].Fields = ring.Doc{"n": int32(i), "b": "bee", "a": "ay", "c": true}
	}
	failures, err := sender.sendFrame(ctx, docs)
	if err != nil || len(failures) != 0 {
		t.Fatalf("sendFrame: failures %v, error %v", failures, err)
	}
	select {
	case <-relay.Dropped():
	default:
		t.Fatal("the relay never dropped a reply, so the test did not exercise a lost reply")
	}
	if sender.stats.Deduped != 5 || sender.stats.Applied != 0 {
		t.Errorf("applied %d and deduped %d; want the resend answered Deduped for all 5 (the server applied the first send)", sender.stats.Applied, sender.stats.Deduped)
	}
	count, err := direct.Bucket("app", "users").Count(ctx, nil)
	if err != nil || count != 5 {
		t.Errorf("count = %d (error %v), want 5: a resend must not add documents", count, err)
	}
}

// TestOversizeFrameOnALiveRingIsHalvedAndEveryDocumentLands: three documents of 12 MiB do not
// fit one 32 MiB frame. The ring client refuses to encode such a frame (it says so before a
// byte is sent), and the sender must treat that as "too large", halve, and load all three,
// instead of stopping the run.
func TestOversizeFrameOnALiveRingIsHalvedAndEveryDocumentLands(t *testing.T) {
	_, client := newRingDriverHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateBucket(ctx, "app", "big", []ring.FieldDecl{{Name: "s", Type: "string"}}); err != nil {
		t.Fatal(err)
	}
	sender := newRingBatchSender(client, "app", "big", 100, 1)
	payload := strings.Repeat("x", 12<<20)
	docs := make([]ringIngestDoc, 3)
	for i := range docs {
		docs[i] = ringIngestDoc{Ordinal: int64(i + 1), ID: fmt.Sprintf("d%d", i), Fields: ring.Doc{"s": payload}, Bytes: len(payload)}
	}
	failures, err := sender.sendFrame(ctx, docs)
	if err != nil || len(failures) != 0 {
		t.Fatalf("sendFrame: failures %v, error %v; want all three documents loaded", failures, err)
	}
	if sender.stats.Applied != 3 || sender.stats.Halvings == 0 {
		t.Errorf("applied %d and halvings %d, want 3 applied after at least one halving", sender.stats.Applied, sender.stats.Halvings)
	}
	count, err := client.Bucket("app", "big").Count(ctx, nil)
	if err != nil || count != 3 {
		t.Errorf("count %d (error %v), want 3", count, err)
	}
}

// leaseLapsedRefusal is the refusal a member answers while its lease is lapsed: decided at
// admission, so nothing was written.
func leaseLapsedRefusal() error {
	return &ring.Error{Code: ringwire.CodeLeaseLapsed, Message: "node node1 stopped serving reads and writes 1966 ms ago because it could not renew its lease. Nothing was written."}
}

// TestIngestWaitsOutALeaderlessWindow (BUG-1127): a Raft leader that steps down under load
// leaves the ring leaderless for a few seconds, and every member answers LEASE_LAPSED or
// NO_QUORUM meanwhile. The frame is sent again under its one request id past the three resends
// of the other transients, and the ingest completes.
func TestIngestWaitsOutALeaderlessWindow(t *testing.T) {
	for _, whole := range []bool{false, true} {
		sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
			answers := appliedAnswers(len(frame.docs))
			if attempt > 4 {
				return answers, nil
			}
			if whole {
				return nil, &ring.Error{Code: ringwire.CodeNoQuorum, Message: "this node cannot see a majority of the cluster's 3 voters"}
			}
			for i := range answers {
				answers[i].Err = leaseLapsedRefusal()
			}
			return answers, nil
		})
		failures, err := sender.sendFrame(context.Background(), numberedDocs(3))
		if err != nil || len(failures) != 0 {
			t.Fatalf("whole-frame refusal %v: failures %v, error %v; want the frame to land after the window", whole, failures, err)
		}
		if len(*frames) != 5 {
			t.Fatalf("whole-frame refusal %v: %d sends, want 5 (four refused, then applied)", whole, len(*frames))
		}
		for _, frame := range *frames {
			if frame.id != (*frames)[0].id {
				t.Fatalf("whole-frame refusal %v: a resend changed the request id", whole)
			}
		}
	}
}

// TestIngestLeaderlessWaitEnds (BUG-1127): a ring that stays leaderless past ringLeaderlessWait
// ends the wait, and the refusal is reported as it came: the documents for per-document answers,
// the error for a refusal of the whole frame.
func TestIngestLeaderlessWaitEnds(t *testing.T) {
	for _, whole := range []bool{false, true} {
		sender, frames := scriptedSender(func(_ int, frame recordedFrame) ([]ringDocAnswer, error) {
			if whole {
				return nil, leaseLapsedRefusal()
			}
			answers := appliedAnswers(len(frame.docs))
			for i := range answers {
				answers[i].Err = leaseLapsedRefusal()
			}
			return answers, nil
		})
		failures, err := sender.sendFrame(context.Background(), numberedDocs(2))
		if whole {
			if !isLeaderlessRefusal(err) {
				t.Fatalf("whole-frame refusal: error %v, want the LEASE_LAPSED refusal", err)
			}
		} else if err != nil || len(failures) != 2 {
			t.Fatalf("per-document refusal: failures %v, error %v; want both documents refused", failures, err)
		}
		// 200+400+...+1000 ms, then 1 s a resend: the 30 s bound is passed on the 33rd send.
		if len(*frames) < 30 || len(*frames) > 40 {
			t.Errorf("whole-frame refusal %v: %d sends, want about 33 within the 30 s bound", whole, len(*frames))
		}
	}
}

// TestAnInterruptedResendStillCountsTheDocumentsTheRingAnswered (BUG-1187): a frame whose
// first attempt was answered with applied documents and one transient refusal is waiting to
// resend when the context is cancelled. The documents the ring already applied must be in the
// snapshot even though the resend never started.
func TestAnInterruptedResendStillCountsTheDocumentsTheRingAnswered(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		answers := appliedAnswers(len(frame.docs))
		if attempt == 1 {
			answers[3].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
			return answers, nil
		}
		return answers, nil
	})
	sender.pause = func(pauseCtx context.Context, _ int) error {
		cancel()
		return pauseCtx.Err()
	}
	_, err := sender.sendFrame(ctx, numberedDocs(4))
	if got, want := sender.snapshot().Applied, int64(3); got != want {
		t.Errorf("applied = %d, want %d (the documents the ring answered before the resend was abandoned)", got, want)
	}
	if len(*frames) != 1 {
		t.Errorf("%d frames, want 1: the context was cancelled during the pause before the resend", len(*frames))
	}
	var unknown *ringOutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) {
		t.Errorf("sendFrame error = %v, want *ringOutcomeUnknownError wrapping context.Canceled", err)
	}
	if unknown != nil && (unknown.Documents != 1 || unknown.FirstOrdinal != 4 || unknown.LastOrdinal != 4) {
		t.Errorf("unknown = %d documents, ordinals %d to %d, want 1 document, ordinals 4 to 4 (the one the ring refused)",
			unknown.Documents, unknown.FirstOrdinal, unknown.LastOrdinal)
	}
}

// TestACancelledResendTransportStillCountsTheEarlierAnswers (BUG-1187): the cancellation can
// arrive from the resend's own transport call, which returns no answers, not only from the
// pause. The first attempt's answers are still what the ring confirmed.
func TestACancelledResendTransportStillCountsTheEarlierAnswers(t *testing.T) {
	sender, _ := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		if attempt == 2 {
			return nil, context.Canceled
		}
		answers := appliedAnswers(len(frame.docs))
		answers[3].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
		return answers, nil
	})
	_, err := sender.sendFrame(context.Background(), numberedDocs(4))
	if got, want := sender.snapshot().Applied, int64(3); got != want {
		t.Errorf("applied = %d, want %d", got, want)
	}
	var unknown *ringOutcomeUnknownError
	if !errors.As(err, &unknown) || unknown.Documents != 1 || !errors.Is(unknown.Cause, context.Canceled) {
		t.Errorf("sendFrame error = %v, want *ringOutcomeUnknownError for 1 document with Cause context.Canceled", err)
	}
}

// TestAResendLostAfterEarlierAnswersCountsThem (BUG-1187): the first attempt answered three
// documents applied and left the fourth transient; the resends then lose the connection and
// answer nothing, ending in an unknown outcome. The three applied documents are still counted
// and only the fourth is reported unknown.
func TestAResendLostAfterEarlierAnswersCountsThem(t *testing.T) {
	sentinel := errors.New("ring: the connection to the ring ended")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
	sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		if attempt == 1 {
			answers := appliedAnswers(len(frame.docs))
			answers[3].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
			return answers, nil
		}
		return nil, sentinel
	})
	_, err := sender.sendFrame(context.Background(), numberedDocs(4))
	if got, want := sender.snapshot().Applied, int64(3); got != want {
		t.Errorf("applied = %d, want %d (the documents answered applied before the resends lost the connection)", got, want)
	}
	var unknown *ringOutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, sentinel) {
		t.Fatalf("sendFrame error = %v, want *ringOutcomeUnknownError wrapping the lost connection", err)
	}
	if unknown.Documents != 1 || unknown.FirstOrdinal != 4 || unknown.LastOrdinal != 4 {
		t.Errorf("unknown = %d documents, ordinals %d to %d, want 1 document, ordinal 4", unknown.Documents, unknown.FirstOrdinal, unknown.LastOrdinal)
	}
	if len(*frames) != 4 {
		t.Errorf("%d frames, want 4 (the send and three resends)", len(*frames))
	}
}

// TestAWholeFrameRefusalWithNoAnswersAfterEarlierAnswersCountsThem (BUG-1187): the resend is
// refused as a whole with no per-document answers after the first attempt applied three
// documents. The refusal still ends the frame, and the three confirmed documents are counted.
func TestAWholeFrameRefusalWithNoAnswersAfterEarlierAnswersCountsThem(t *testing.T) {
	refusal := &ring.Error{Code: ringwire.CodeInvalidArgument, Message: "the frame is refused"}
	sender, _ := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		if attempt == 1 {
			answers := appliedAnswers(len(frame.docs))
			answers[3].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
			return answers, nil
		}
		return nil, refusal
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(4))
	var unknown *ringOutcomeUnknownError
	if failures != nil || !errors.Is(err, refusal) || errors.As(err, &unknown) {
		t.Errorf("sendFrame = %v, %v, want nil failures and the refusal itself, not an unknown outcome", failures, err)
	}
	if got, want := sender.snapshot().Applied, int64(3); got != want {
		t.Errorf("applied = %d, want %d (the documents answered applied before the refusal)", got, want)
	}
}

// TestAWholeFrameRefusalAfterEarlierAnswersKeepsTheOldReport (BUG-1187): a refusal that is not a
// cancellation ends the frame as before: the error itself, and only the latest answers counted.
func TestAWholeFrameRefusalAfterEarlierAnswersKeepsTheOldReport(t *testing.T) {
	refusal := &ring.Error{Code: ringwire.CodeInvalidArgument, Message: "the frame is refused"}
	sender, _ := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		answers := appliedAnswers(len(frame.docs))
		if attempt == 1 {
			answers[3].Err = &ring.Error{Code: ringwire.CodeOwnerDown, Message: "the owner is down"}
			return answers, nil
		}
		return answers, refusal
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(4))
	var unknown *ringOutcomeUnknownError
	if failures != nil || !errors.Is(err, refusal) || errors.As(err, &unknown) {
		t.Errorf("sendFrame = %v, %v, want nil failures and the refusal itself, not an unknown outcome", failures, err)
	}
	if got, want := sender.snapshot().Applied, int64(4); got != want {
		t.Errorf("applied = %d, want %d (the latest answers, not the first attempt's)", got, want)
	}
}

// TestIngestResendsASpanAnsweredUnknown (BUG-1150): an owner whose lease lapsed as it answered
// says "unknown" for a write it holds durably. Every ingest write is an upsert, so the frame is
// sent again under the same request id inside the leaderless wait, and the documents are counted
// once, from the answer that vouches for them.
func TestIngestResendsASpanAnsweredUnknown(t *testing.T) {
	sender, frames := scriptedSender(func(attempt int, frame recordedFrame) ([]ringDocAnswer, error) {
		answers := appliedAnswers(len(frame.docs))
		if attempt == 1 {
			answers[1].Outcome = ringDocOutcomeUnknown
			answers[2].Outcome = ringDocOutcomeUnknown
			return answers, nil
		}
		for i := range answers {
			answers[i].Deduped = i != 1 && i != 2
		}
		return answers, nil
	})
	failures, err := sender.sendFrame(context.Background(), numberedDocs(4))
	if err != nil || len(failures) != 0 {
		t.Fatalf("failures %v, error %v; want the span resent and the frame to land", failures, err)
	}
	if len(*frames) != 2 || (*frames)[1].id != (*frames)[0].id {
		t.Fatalf("%d sends; want 2 under one request id", len(*frames))
	}
	if sender.stats.Applied != 2 || sender.stats.Deduped != 2 {
		t.Errorf("counted %d applied and %d deduped, want 2 and 2: each document once, from the second answer", sender.stats.Applied, sender.stats.Deduped)
	}
}
