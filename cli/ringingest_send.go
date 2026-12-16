package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	// ringMaxResends is how many times a frame is sent again after the first send, on a lost
	// connection or on answers that clear by waiting, before the outcome is called unknown.
	ringMaxResends = 3
	// ringLeaderlessWait is how long a frame keeps being sent again while the ring answers
	// LEASE_LAPSED or NO_QUORUM, or answers a document "unknown" (BUG-1150: a lease that lapsed
	// as the owner answered). The two refusals are decided at admission, so nothing was written, and both
	// last while the cluster elects a leader: measured at 1 to 2.5 s with repeated elections under
	// load (BUG-1127). 30 s is the Go driver's own per-call bound for the same wait.
	ringLeaderlessWait = 30 * time.Second
	// ringMaxPause caps the growing pause between resends, so a long wait still retries often.
	ringMaxPause = time.Second
	// ringFrameByteBudget is the most document bytes one frame is cut to. The frame limit is
	// 32 MiB; a small budget keeps a frame's apply time short and its resend cheap.
	ringFrameByteBudget = 2 << 20
	// ringMaxBatchDocuments is the most operations one RING_BATCH carries.
	ringMaxBatchDocuments = 255
)

// ringIngestDoc is one document ready to send: its rendered id, its scalar fields, and the
// position and bytes needed to report or reject it.
type ringIngestDoc struct {
	// Ordinal is the document's position in the file, counted from 1.
	Ordinal int64
	// ID is the rendered _id (ringid.go).
	ID string
	// Fields are the document's top-level members except _id.
	Fields ring.Doc
	// Source is the document's input bytes, for the rejects file.
	Source []byte
	// Bytes is the size that counts against a frame's byte budget.
	Bytes int
}

// ringDocOutcomeUnknown is the driver's word for a write the owner holds durably but cannot
// vouch reached enough copies (ring/types.go:WriteResult.Outcome; the server's
// cluster/machine/outcome.go:OutcomeUnknown). It is not an applied write, and the port carries
// it through ringDocAnswer.Outcome instead of dropping it (BUG-1041).
const ringDocOutcomeUnknown = "unknown"

// ringDocAnswer is what the ring said about one document of a frame.
type ringDocAnswer struct {
	// Err is the refusal of this document, or nil when it was answered.
	Err error
	// Deduped says an earlier send of the frame under the same request id had applied it.
	Deduped bool
	// Outcome is the owner's word about the write (ring/types.go:WriteResult.Outcome):
	// "applied", "applied_degraded" or "unknown". It is carried so a document the owner could
	// not vouch for is never counted applied; restore turns it into a transient refusal, ingest
	// into ringOutcomeUnknownError.
	Outcome string
}

// ringDocFailure is a document the ring refused or the client could not build.
type ringDocFailure struct {
	Doc ringIngestDoc
	Err error
}

// text is the sentence for the report: the document by position, then the ring's own words.
func (f ringDocFailure) text(file string) string {
	if refusal, isRefusal := ringRefusalOf(f.Err); isRefusal {
		text := fmt.Sprintf("Document %s of %s was refused: %s: %s", formatCount(f.Doc.Ordinal), file, refusal.Code, terminalSafeText(refusal.Message))
		if ringCatchUpRefusal(f.Err) {
			text += " " + writeCatchUpFix()
		}
		return text
	}
	return fmt.Sprintf("Document %s of %s was refused: %s", formatCount(f.Doc.Ordinal), file, strings.TrimPrefix(f.Err.Error(), "ring: "))
}

// ringSendStats counts what the sender did, for the report.
type ringSendStats struct {
	Applied, Deduped int64
	Resends          int
	Halvings         int
}

// ringOutcomeUnknownError says a frame was sent and never answered, even after the resends:
// the documents it held may or may not have been written. The report names the span so the
// user can run the same command again, which is safe because every document is an upsert.
type ringOutcomeUnknownError struct {
	Documents                 int
	FirstOrdinal, LastOrdinal int64
	Cause                     error
}

// Error states the facts.
func (e *ringOutcomeUnknownError) Error() string {
	return fmt.Sprintf("documents %s to %s (%s of them) were sent and the ring never confirmed them: %v",
		formatCount(e.FirstOrdinal), formatCount(e.LastOrdinal), formatCount(int64(e.Documents)), e.Cause)
}

func (e *ringOutcomeUnknownError) Unwrap() error { return e.Cause }

// ringDocAnswersOf turns a batch result into the answers the ingest sender judges. It is the
// ingest twin of cli/ringrestore_send.go:restoreAnswersOf: the transport and its test both call
// it, so the owner's word for a write cannot be dropped between the wire and settle, which is
// BUG-1041's root cause. A refusal stays a refusal and keeps the owner's outcome beside it.
func ringDocAnswersOf(result ring.BatchResult) []ringDocAnswer {
	answers := make([]ringDocAnswer, len(result.Answers))
	for index, answer := range result.Answers {
		answers[index] = ringDocAnswer{Err: answer.Err, Deduped: answer.Write.Deduped, Outcome: answer.Write.Outcome}
	}
	return answers
}

// ringFrame is the resend state of one frame, shared by every attempt to send it. The first
// attempt queues the frame's documents on a driver Batch; a resend sends that same Batch again,
// so hoarddb-go sends each of its per-owner frames again under the request id it kept and the
// owner answers Deduped for what it had applied (BUG-1179). A frame holds one Batch for its
// whole life; halving builds new frames.
type ringFrame struct {
	batch *ring.Batch
	// queued are the positions of the frame's documents that went on the Batch, in Batch order.
	queued []int
	// refused are the answers of the documents the client could not queue, by position.
	refused []ringDocAnswer
}

// ringBatchTransport is what the sender needs of a connection. It is the seam a test
// replaces; the real one is clientBatchTransport.
type ringBatchTransport interface {
	// Upserts sends the documents of one frame and returns one answer per document, in order.
	// The frame is the same value on every attempt for the same documents, so a transport that
	// keeps state on it makes a resend a dedupe. A refusal of the whole frame, or a lost
	// connection, is the error; a frame sent as several per-owner frames of which some failed
	// returns the answers it has beside the error, and the failed documents carry the failure.
	Upserts(ctx context.Context, database, bucket string, docs []ringIngestDoc, frame *ringFrame) ([]ringDocAnswer, error)
	close() error
}

// clientBatchTransport is the ringBatchTransport of a live client.
type clientBatchTransport struct{ client *ring.Client }

func (t clientBatchTransport) close() error { return t.client.Close() }

// Upserts implements ringBatchTransport. A document the client refuses while queueing it (a
// field the bucket does not declare, a value it cannot encode) is that document's failure and
// the rest of the frame is sent without it.
func (t clientBatchTransport) Upserts(ctx context.Context, database, bucket string, docs []ringIngestDoc, frame *ringFrame) ([]ringDocAnswer, error) {
	if frame.batch == nil {
		batch := t.client.NewBatch()
		queueing := t.client.Bucket(database, bucket).In(batch)
		frame.refused = make([]ringDocAnswer, len(docs))
		frame.queued = make([]int, 0, len(docs))
		for index, doc := range docs {
			if _, err := queueing.Upsert(ctx, doc.ID, doc.Fields); err != nil {
				frame.refused[index].Err = err
				continue
			}
			frame.queued = append(frame.queued, index)
		}
		frame.batch = batch
	}
	answers := slices.Clone(frame.refused)
	if len(frame.queued) == 0 {
		return answers, nil
	}
	result, err := frame.batch.Send(ctx)
	if len(result.Answers) == len(frame.queued) {
		for position, answer := range ringDocAnswersOf(result) {
			answers[frame.queued[position]] = answer
		}
		return answers, err
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("the ring answered %d documents of a frame of %d", len(result.Answers), len(frame.queued))
}

// ringBatchSender writes documents to one bucket as upserts in frames of at most maxDocuments
// documents and maxBytes bytes, with up to parallel frames in flight. A frame keeps one
// ringFrame for its whole life: a frame the ring did not confirm is sent again on the same driver
// Batch, so the owner answers Deduped for what it had already applied.
type ringBatchSender struct {
	database, bucket string
	transport        ringBatchTransport
	// pause waits before resend number attempt; a test replaces it.
	pause func(ctx context.Context, attempt int) error
	// now reads the clock that bounds the leaderless wait; a test replaces it.
	now func() time.Time
	// parallel is how many frames may be in flight; 1 or less sends each frame before add returns.
	parallel int

	// mu guards stats, maxDocuments and maxBytes, which frames in flight change together.
	mu                     sync.Mutex
	maxDocuments, maxBytes int
	stats                  ringSendStats

	pending      []ringIngestDoc
	pendingBytes int

	// The fields below belong to the goroutine that calls add and flush.
	running  int
	finished chan ringFrameEnd
	// holding counts the _ids of the frames in flight, so a frame that repeats one waits.
	holding map[string]int
	// failed is the first whole-frame error of a frame in flight; no new frame starts once it is set.
	// alsoFailed counts the whole-frame errors after it, which the stop message mentions.
	failed     error
	alsoFailed int
}

// ringFrameEnd is how one frame in flight ended.
type ringFrameEnd struct {
	failures []ringDocFailure
	err      error
	ids      []string
}

// ringInFlightError is a whole-frame failure that stopped the run while other frames were in
// flight. The error text is the cause's; Others lets the report say the other frames were
// finished and counted.
type ringInFlightError struct {
	cause  error
	Others int
	// AlsoFailed is how many of the others failed as a whole too: their documents are not counted.
	AlsoFailed int
}

func (e *ringInFlightError) Error() string { return e.cause.Error() }
func (e *ringInFlightError) Unwrap() error { return e.cause }

// snapshot is the counters as they stand, safe while frames are in flight.
func (s *ringBatchSender) snapshot() ringSendStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// newRingBatchSender sends to bucket through client, with parallel frames in flight.
func newRingBatchSender(client *ring.Client, database, bucket string, batch, parallel int) *ringBatchSender {
	return &ringBatchSender{
		database: database, bucket: bucket, transport: clientBatchTransport{client},
		maxDocuments: min(batch, ringMaxBatchDocuments), maxBytes: ringFrameByteBudget,
		pause: pauseBeforeResend, now: time.Now, parallel: parallel,
	}
}

// pauseBeforeResend waits a little longer before each resend, so a slot that is moving has
// time to finish, and stops at once when the run is cancelled.
func pauseBeforeResend(ctx context.Context, attempt int) error {
	timer := time.NewTimer(min(time.Duration(attempt)*200*time.Millisecond, ringMaxPause))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("stopped while waiting to resend: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}

// close closes the transport. The caller owns the client.
func (s *ringBatchSender) close() {
	_ = s.transport.close()
}

// add queues a document and sends the frame when it is full, returning the documents the ring
// refused in the frames that were answered meanwhile.
func (s *ringBatchSender) add(ctx context.Context, doc ringIngestDoc) ([]ringDocFailure, error) {
	var failures []ringDocFailure
	s.mu.Lock()
	full := len(s.pending) > 0 && (len(s.pending) >= s.maxDocuments || s.pendingBytes+doc.Bytes > s.maxBytes)
	s.mu.Unlock()
	if full {
		flushed, err := s.sendPending(ctx)
		if err != nil {
			return flushed, err
		}
		failures = flushed
	}
	s.pending = append(s.pending, doc)
	s.pendingBytes += doc.Bytes
	return failures, nil
}

// flush sends what is queued and waits for every frame in flight.
func (s *ringBatchSender) flush(ctx context.Context) ([]ringDocFailure, error) {
	failures, err := s.sendPending(ctx)
	rest, waitErr := s.drain()
	failures = append(failures, rest...)
	if err == nil && waitErr != nil {
		err = &ringInFlightError{cause: waitErr, AlsoFailed: s.alsoFailed}
	}
	return failures, err
}

// sendPending hands the queued frame to dispatch.
func (s *ringBatchSender) sendPending(ctx context.Context) ([]ringDocFailure, error) {
	if len(s.pending) == 0 {
		return nil, nil
	}
	docs := s.pending
	s.pending, s.pendingBytes = nil, 0
	return s.dispatch(ctx, docs)
}

// dispatch sends docs as a frame. With one frame in flight allowed it is sendFrame. Otherwise it
// starts the frame in the background once there is room, after the frames already answered are
// collected, and returns their refused documents. A frame that repeats an _id of a frame in
// flight waits for all of them, so two writes of one document never overtake each other. The
// first whole-frame error stops new frames: the frames in flight are waited for and counted, and
// the error comes back with how many they were.
func (s *ringBatchSender) dispatch(ctx context.Context, docs []ringIngestDoc) ([]ringDocFailure, error) {
	if s.parallel <= 1 {
		return s.sendFrame(ctx, docs)
	}
	if s.finished == nil {
		s.finished = make(chan ringFrameEnd, s.parallel)
		s.holding = map[string]int{}
	}
	failures := s.collect()
	if s.failed == nil && s.repeatsInFlight(docs) {
		rest, _ := s.drain()
		failures = append(failures, rest...)
	}
	for s.failed == nil && s.running >= s.parallel {
		failures = append(failures, s.await()...)
	}
	if s.failed != nil {
		others := s.running
		rest, _ := s.drain()
		return append(failures, rest...), &ringInFlightError{cause: s.failed, Others: others, AlsoFailed: s.alsoFailed}
	}
	ids := make([]string, len(docs))
	for index, doc := range docs {
		ids[index] = doc.ID
		s.holding[doc.ID]++
	}
	s.running++
	go func() {
		refused, err := s.sendFrame(ctx, docs)
		s.finished <- ringFrameEnd{failures: refused, err: err, ids: ids}
	}()
	return failures, nil
}

// collect takes in the frames that are already answered, without waiting.
func (s *ringBatchSender) collect() []ringDocFailure {
	var failures []ringDocFailure
	for s.running > 0 {
		select {
		case end := <-s.finished:
			failures = append(failures, s.take(end)...)
		default:
			return failures
		}
	}
	return failures
}

// await waits for one frame in flight.
func (s *ringBatchSender) await() []ringDocFailure { return s.take(<-s.finished) }

// drain waits for every frame in flight and returns the first whole-frame error seen.
func (s *ringBatchSender) drain() ([]ringDocFailure, error) {
	var failures []ringDocFailure
	for s.running > 0 {
		failures = append(failures, s.await()...)
	}
	return failures, s.failed
}

// take accounts for one frame that ended.
func (s *ringBatchSender) take(end ringFrameEnd) []ringDocFailure {
	s.running--
	for _, id := range end.ids {
		if s.holding[id]--; s.holding[id] == 0 {
			delete(s.holding, id)
		}
	}
	switch {
	case end.err != nil && s.failed == nil:
		s.failed = end.err
	case end.err != nil:
		s.alsoFailed++
	}
	return end.failures
}

// repeatsInFlight reports whether any document of docs has the _id of a frame in flight.
func (s *ringBatchSender) repeatsInFlight(docs []ringIngestDoc) bool {
	for _, doc := range docs {
		if s.holding[doc.ID] > 0 {
			return true
		}
	}
	return false
}

// sendFrame sends docs as one frame, resending and halving as the answers require. The
// returned failures are documents refused one by one; the error is a refusal of the whole
// frame, or ringOutcomeUnknownError when some or all documents have no confirmed answer. A
// frame the ring refuses with LEASE_LAPSED or NO_QUORUM, or answers with an unknown outcome, is
// sent again until ringLeaderlessWait has passed since the first send; every other cause of a
// resend has ringMaxResends.
func (s *ringBatchSender) sendFrame(ctx context.Context, docs []ringIngestDoc) ([]ringDocFailure, error) {
	frame := &ringFrame{}
	deadline := s.now().Add(ringLeaderlessWait)
	resends := 0
	// Keep the last full answers so a context error before the resend still counts what the
	// ring had already applied or deduped (BUG-1187).
	var answered []ringDocAnswer
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			s.mu.Lock()
			s.stats.Resends++
			s.mu.Unlock()
			if err := s.pause(ctx, attempt); err != nil {
				if len(answered) > 0 {
					return s.unknownFrame(docs, answered, err)
				}
				return nil, err
			}
		}
		answers, err := s.transport.Upserts(ctx, s.database, s.bucket, docs, frame)
		if len(answers) == len(docs) {
			answered = answers
		}
		leaderless := s.now().Before(deadline)
		switch {
		case err == nil:
			// An unknown outcome is safe to resend because every ingest write is an upsert
			// under this frame's request id (BUG-1150); a general client could duplicate.
			if leaderless && (anyLeaderless(answers) || anyUnknown(answers)) {
				continue
			}
			if resends < ringMaxResends && anyTransient(answers) {
				resends++
				continue
			}
			return s.settle(docs, answers)
		case isFrameTooLarge(err):
			return s.halve(ctx, docs, err)
		case ringFrameUnknown(err):
			// The frame was written and its outcome was never confirmed: it may or may not
			// have been applied. It goes again whole under the same id, where the owner
			// answers Deduped for what it applied and runs the rest at the same positions,
			// and after the resends the only honest report is that the outcome is unknown.
			if resends < ringMaxResends {
				resends++
				continue
			}
			return s.unknownFrame(docs, answered, err)
		case leaderless && isLeaderlessRefusal(err):
			continue
		default:
			if len(answered) > 0 && (ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return s.unknownFrame(docs, answered, err)
			}
			s.settleAnswered(docs, answered)
			return nil, err
		}
	}
}

// unknownFrame ends a frame whose outcome stayed unknown after the resends. A frame the driver
// sent as several per-owner frames can come back with some of them answered: those documents
// are counted, and the unknown outcome names only the ones that were not.
func (s *ringBatchSender) unknownFrame(docs []ringIngestDoc, answers []ringDocAnswer, cause error) ([]ringDocFailure, error) {
	unconfirmed := s.settleAnswered(docs, answers)
	if len(unconfirmed) == 0 {
		unconfirmed = docs
	}
	return nil, &ringOutcomeUnknownError{Documents: len(unconfirmed), FirstOrdinal: unconfirmed[0].Ordinal, LastOrdinal: unconfirmed[len(unconfirmed)-1].Ordinal, Cause: cause}
}

// settleAnswered counts the documents a frame that failed as a whole did get answers for, and
// returns the documents with no answer. A document of a frame the driver sent as several
// per-owner frames carries the failure of its own frame in Err, so a refusal is never reported
// document by document here: the run stops on the frame's error. answers is nil for a frame that
// was one request.
func (s *ringBatchSender) settleAnswered(docs []ringIngestDoc, answers []ringDocAnswer) []ringIngestDoc {
	if len(answers) != len(docs) {
		return nil
	}
	var unanswered []ringIngestDoc
	for index, answer := range answers {
		if answer.Err != nil || answer.Outcome == ringDocOutcomeUnknown {
			unanswered = append(unanswered, docs[index])
			continue
		}
		s.count(answer)
	}
	return unanswered
}

// count adds one answered document to the totals.
func (s *ringBatchSender) count(answer ringDocAnswer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if answer.Deduped {
		s.stats.Deduped++
		return
	}
	s.stats.Applied++
}

// isLeaderlessRefusal reports whether err is LEASE_LAPSED or NO_QUORUM: refusals decided at
// admission that last while the cluster elects a leader.
func isLeaderlessRefusal(err error) bool {
	code, isRefusal := ringRefusalCodeOf(err)
	return isRefusal && (code == ringwire.CodeLeaseLapsed || code == ringwire.CodeNoQuorum)
}

// anyLeaderless reports whether any answer is a leaderless refusal.
func anyLeaderless(answers []ringDocAnswer) bool {
	for _, answer := range answers {
		if isLeaderlessRefusal(answer.Err) {
			return true
		}
	}
	return false
}

// anyUnknown reports whether the owner answered any document "unknown": held durably, but its
// lease lapsed before it could vouch for the copies.
func anyUnknown(answers []ringDocAnswer) bool {
	for _, answer := range answers {
		if answer.Err == nil && answer.Outcome == ringDocOutcomeUnknown {
			return true
		}
	}
	return false
}

// settle counts the answers and returns the documents that were refused, and the span whose
// outcome the owner could not vouch for. A document answered "unknown" is neither applied nor
// refused: the owner holds it durably but cannot vouch that it reached enough copies. sendFrame
// resends such a frame within ringLeaderlessWait; one still unknown after it stops the run at exit 8 naming the span instead of reporting it written (BUG-1041). Every other answer
// is counted as before.
func (s *ringBatchSender) settle(docs []ringIngestDoc, answers []ringDocAnswer) ([]ringDocFailure, error) {
	var failures []ringDocFailure
	var unknown []ringIngestDoc
	for index, answer := range answers {
		switch {
		case answer.Err != nil:
			failures = append(failures, ringDocFailure{Doc: docs[index], Err: answer.Err})
		case answer.Outcome == ringDocOutcomeUnknown:
			unknown = append(unknown, docs[index])
		default:
			s.count(answer)
		}
	}
	if len(unknown) > 0 {
		return failures, &ringOutcomeUnknownError{
			Documents: len(unknown), FirstOrdinal: unknown[0].Ordinal, LastOrdinal: unknown[len(unknown)-1].Ordinal,
			Cause: errors.New("the owner answered no outcome it could vouch for: it holds the document durably but cannot confirm that it reached enough copies"),
		}
	}
	return failures, nil
}

// halve splits a frame the ring refused for its size, remembers the smaller size for the
// frames that follow, and sends the halves. One document that is too large alone is that
// document's failure.
func (s *ringBatchSender) halve(ctx context.Context, docs []ringIngestDoc, refusal error) ([]ringDocFailure, error) {
	if len(docs) == 1 {
		return []ringDocFailure{{Doc: docs[0], Err: refusal}}, nil
	}
	half := len(docs) / 2
	var bytes int
	for _, doc := range docs {
		bytes += doc.Bytes
	}
	s.mu.Lock()
	s.stats.Halvings++
	s.maxDocuments = min(s.maxDocuments, half)
	s.maxBytes = min(s.maxBytes, max(bytes/2, 1))
	s.mu.Unlock()
	first, err := s.sendFrame(ctx, docs[:half])
	if err != nil {
		return first, err
	}
	second, err := s.sendFrame(ctx, docs[half:])
	return append(first, second...), err
}

// anyTransient reports whether an answer is a refusal that clears by waiting (a slot that is
// moving, an owner that is down): the document is not at fault, so the frame is sent again.
func anyTransient(answers []ringDocAnswer) bool {
	for _, answer := range answers {
		if ringWriteTransient(answer.Err) {
			return true
		}
	}
	return false
}

// isFrameTooLarge recognises a frame over the size limit, in the three shapes the driver
// produces. The wire refuses to number a batch of more operations than a frame carries
// (ringwire.CheckBatchSize) with an INVALID_ARGUMENT before anything is built; the driver's link
// refuses to write a frame over the protocol limit (hoarddbwire.ErrFrameTooLarge); and a server
// that is sent one anyway answers INVALID_ARGUMENT with transport/message.go's own sentence,
// which names "the frame limit". An INVALID_ARGUMENT that names something else (a field the
// bucket does not declare) is not a frame to halve.
func isFrameTooLarge(err error) bool {
	var encoding *ringwire.Error
	if errors.As(err, &encoding) && encoding.Code == ringwire.CodeInvalidArgument {
		return true
	}
	if errors.Is(err, hoarddbwire.ErrFrameTooLarge) {
		return true
	}
	refusal, isRefusal := ringRefusalOf(err)
	return isRefusal && refusal.Code == ringwire.CodeInvalidArgument && strings.Contains(refusal.Message, "frame limit")
}
