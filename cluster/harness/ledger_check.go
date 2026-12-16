package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/internal/hostslowness"
)

// The invariant names the fault tables print.
// DefaultSettle is how long Ledger.Check keeps re-reading when CheckOptions.Settle is zero.
const DefaultSettle = 15 * time.Second

const (
	InvNoAckedWriteLost   = "no-acked-write-lost"
	InvReadsMonotone      = "reads-monotone-per-client"
	InvOneTailPerPair     = "one-tail-per-pair"
	InvAckVocabularySound = "ack-vocabulary-sound"
	InvRefusalsAreNamed   = "refusals-are-named"
	InvQuiescenceConverge = "quiescence-converges"
)

const (
	defaultSettle = DefaultSettle
	// refusalHold is the design hold at the default timings, step_down_ms + heartbeat_ms =
	// 2.1 s: how long a restarted node holds the pairs it owns by design. It never scales,
	// because it is not a budget for work the host may stretch. A shorter figure calls a
	// correct hold a violation (with a bound of 2 s, six of 24 replays of one seed failed on
	// rows of 2.02 to 2.33 s behind a restart); a longer one hides a real refusal window.
	refusalHold = 2100 * time.Millisecond
	// refusalSlack is the 0.9 s every refusal bound carries beyond the time its cause takes
	// (the default bound and a STOPPING row's drain): the copies' answers and a catch-up, or
	// an election, measured at 0.4 to 1.0 s on the test VMs. It is the only part of the bound
	// that is slack for work the host may stretch, so it scales with how slow the host
	// was during the row and the 2.1 s hold does not (BUG-1132). The election is the harness's,
	// at its 150 ms Raft timers, not the product's 400 ms: 0.9 s covers one split vote at 150 ms
	// (raft-timings spec, section 9).
	refusalSlack = 900 * time.Millisecond
)

// refusalBounds is what I5 holds a row of refusals to. The default bound is how long a
// running node may refuse every request through it before I5 calls it "forever": the design
// hold plus the slack, the slack scaled by how slow the host was. It is a time, not a count
// of requests, because a count is as long as the client is slow: 50 refusals were 0.9 s for
// the seeded schedule's clients and would be 9 s for a client ten times slower (BUG-0998).
// cmd/faultctl's verify uses the same 3 s (--max-refused-ms) and does not scale it: it judges
// server processes it has no record of.
type refusalBounds struct {
	// maxRefusedFor replaces the default bound when a row set CheckOptions.MaxRefusedFor.
	maxRefusedFor time.Duration
	// slowness is how slow the host was between two readings of the process's usage: the
	// row's start and its latest refusal.
	slowness func(from, to hostslowness.Usage) float64
}

// slownessOf is a refusalBounds.slowness that answers hostSlowness for every row.
func slownessOf(hostSlowness float64) func(_, _ hostslowness.Usage) float64 {
	return func(_, _ hostslowness.Usage) float64 { return hostSlowness }
}

// refusalSlackFor is refusalSlack on a host hostSlowness times as slow as a quiet one.
func refusalSlackFor(hostSlowness float64) time.Duration {
	return time.Duration(float64(refusalSlack) * hostSlowness)
}

// namedRefusals are the codes a running node may answer with while a fault is on (I5).
var namedRefusals = []cluster.Code{
	cluster.CodeLeaseLapsed, cluster.CodeNoQuorum, cluster.CodeNotOwner, cluster.CodeStateMoved,
	cluster.CodeRFUnsupported, cluster.CodeInvalidArgument, cluster.CodeOwnerDown, cluster.CodeUnavailable,
	// STALE_EPOCH is the fence's client face while a membership change commits
	// (the entry ring conventions spec section 7); the run-length bound still guards "not forever".
	cluster.CodeStaleEpoch,
	// DECL_UNAVAILABLE is what a node with no cached declaration answers while the node that
	// stores the declaration is out (conventions section 20, "When the declaration owner is
	// down"): a restarted node's cache is empty, so a restart beside a kill causes it (BUG-1002).
	cluster.CodeDeclUnavailable,
	// STOPPING is what a node that drains before a clean stop answers a write, at the stopping node and
	// through another member's forward; the run bound below exempts it (see maxStoppingFor).
	cluster.CodeStopping,
}

// Check judges everything recorded against the six invariants and returns one Verdict each,
// in a fixed order. It never fails the test: the caller decides what a row expects.
func (l *Ledger) Check(ctx context.Context, c *Cluster, opts CheckOptions) []Verdict {
	if opts.Settle <= 0 {
		opts.Settle = defaultSettle
	}
	// Each row is judged by the host's record over the row itself, unless the caller pinned a factor.
	bounds := refusalBounds{maxRefusedFor: opts.MaxRefusedFor, slowness: hostslowness.Stretch}
	if opts.HostSlowness > 0 {
		bounds.slowness = slownessOf(opts.HostSlowness)
	}
	l.mu.Lock()
	snap := ledgerSnapshot{acks: slices.Clone(l.acks), obs: slices.Clone(l.obs), events: slices.Clone(l.events), ledger: l}
	l.mu.Unlock()

	lost, present := l.judgeLoss(ctx, c, snap, opts)
	excused := excusedLines(snap, opts.Lost)
	refusals, nearest := snap.withStopDrain(opts.StopDrain).judgeRefusals(bounds)
	if nearest != "" {
		// The margin is what tells a load effect from a real window when a row goes red (BUG-1132).
		l.tb.Logf("%s: %s", InvRefusalsAreNamed, nearest)
	}
	verdicts := []Verdict{
		lost,
		snap.checkMonotone(opts.Lost),
		snap.checkOneTail(),
		snap.checkVocabulary(),
		refusals,
		l.checkQuiescence(ctx, c, opts.Settle),
	}
	for i := range verdicts {
		verdicts[i].Excused = slices.Concat(excused, verdicts[i].Excused)
	}
	l.logRun(snap, verdicts, excused, present)
	return verdicts
}

// ledgerSnapshot is what Check judges: the records as they stood when it began.
type ledgerSnapshot struct {
	acks   []ackRec
	obs    []obsRec
	events []Event
	ledger *Ledger
	// stopDrain is the run's stop_drain_ms, which bounds a run of STOPPING (checkRefusals).
	stopDrain time.Duration
}

func (s ledgerSnapshot) withStopDrain(stopDrain time.Duration) ledgerSnapshot {
	s.stopDrain = stopDrain
	return s
}

func (s ledgerSnapshot) eventBefore(n int) *Event { return eventBefore(s.events, n) }

func verdictOf(name string, problems []string, after *Event) Verdict {
	if len(problems) == 0 {
		return Verdict{Name: name, OK: true}
	}
	return Verdict{Name: name, Detail: strings.Join(problems, "; "), Problems: problems, After: after}
}

// judgeLoss is I1: every acknowledged write outside the declared loss set is readable once
// the cluster has settled. It also reports the declared ids that turned out readable.
//
// Precondition: writers to one id are serialised (one writer at a time per id), because
// "latest ack" and "came after it" are the ledger's record order of acks; two concurrent
// writers of one id can ack in an order that is not the order the owner applied them, and the
// check would then call a correct run lost.
func (l *Ledger) judgeLoss(ctx context.Context, c *Cluster, snap ledgerSnapshot, opts CheckOptions) (Verdict, []string) {
	return judgeLossWith(ctx, func(ctx context.Context, id string, acked []ackRec) readAnswer {
		return l.readAnswerFor(ctx, c, id, acked)
	}, snap, opts)
}

// readAnswer is what asking every running node for one id came to.
type readAnswer struct {
	// why is every node's answer, empty when the id was readable.
	why string
	ok  bool
	// refusedOnly is set when no node answered with a document or with NOT_FOUND: every answer was
	// a refusal or an error, so the node could not serve the read, which is not the same as the
	// write being absent (BUG-1080).
	refusedOnly bool
}

// readFunc asks the cluster once for id against its acknowledged writes.
type readFunc func(ctx context.Context, id string, acked []ackRec) readAnswer

// judgeLossWith is judgeLoss over a reader, so the verdict logic is testable without a cluster.
func judgeLossWith(ctx context.Context, read readFunc, snap ledgerSnapshot, opts CheckOptions) (Verdict, []string) {
	// need[id] is every acknowledged write of id in the order the ledger recorded the acks.
	need := map[string][]ackRec{}
	for _, rec := range snap.acks {
		need[rec.ID] = append(need[rec.ID], rec)
	}
	pending := map[string]readAnswer{}
	var present []string
	for id := range need {
		if reason, declared := opts.Lost[id]; declared {
			if a := read(ctx, id, need[id]); a.ok {
				present = append(present, fmt.Sprintf("%s: excused but present (%s)", id, reason))
			}
			continue
		}
		pending[id] = readAnswer{why: "never read"}
	}
	deadline := time.Now().Add(opts.Settle)
	for len(pending) > 0 {
		for id := range pending {
			if a := read(ctx, id, need[id]); a.ok {
				delete(pending, id)
			} else {
				pending[id] = a
			}
		}
		if len(pending) == 0 || ctx.Err() != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	ids := make([]string, 0, len(pending))
	for id := range pending {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	// The verdict stays what the settle bound says, but a write that is only refused (a lapsed lease,
	// a majority not seen) is not the same finding as one that is gone: keep asking for lateGrace
	// longer and say whether the write turned up, so the report tells unavailable from lost.
	late, turnedUp := readLate(ctx, read, ids, need, lateGraceFactor*opts.Settle)
	var problems, findings []string
	for _, id := range ids {
		rec := need[id][len(need[id])-1]
		line := fmt.Sprintf("acked write %s (client %q seq %d, %s/%d via %s, served by %s) is not readable after %s: %s; %s",
			id, rec.Client, rec.Seq, rec.Outcome, rec.Copies, rec.Via, rec.ServedBy, opts.Settle, pending[id].why, late[id])
		// Every node only refused at the bound and the write turned up inside the grace: the cluster
		// was unavailable, nothing was lost. The pass still reports it, as an availability finding.
		if pending[id].refusedOnly && turnedUp[id] {
			findings = append(findings, "availability: "+line)
			continue
		}
		problems = append(problems, line)
	}
	verdict := verdictOf(InvNoAckedWriteLost, problems, snap.eventBefore(len(snap.events)))
	verdict.Findings = findings
	return verdict, present
}

// lateGraceFactor sets how much longer a write that missed the settle bound is looked for, to tell a
// cluster that was unavailable at the bound from one that lost the write.
const lateGraceFactor = 3 // times the settle bound: 45 s at the default 15 s

// readLate keeps reading the ids still pending after the settle bound for grace more and says
// for each whether it turned up and when, or that it was still unreadable.
func readLate(ctx context.Context, read readFunc, ids []string, need map[string][]ackRec, grace time.Duration) (map[string]string, map[string]bool) {
	out := make(map[string]string, len(ids))
	turnedUp := map[string]bool{}
	began := time.Now()
	waiting := map[string]bool{}
	for _, id := range ids {
		waiting[id] = true
	}
	for len(waiting) > 0 && ctx.Err() == nil && time.Since(began) < grace {
		for id := range waiting {
			if a := read(ctx, id, need[id]); a.ok {
				out[id] = fmt.Sprintf("it was readable %s after the bound: the cluster was unavailable at the bound, the write was not lost", time.Since(began).Round(time.Second))
				turnedUp[id] = true
				delete(waiting, id)
			}
		}
		// A poll interval inside the grace deadline, ended early by the context.
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
	for id := range waiting {
		out[id] = fmt.Sprintf("it was still unreadable %s after the bound", grace)
	}
	return out, turnedUp
}

// readAnswerFor asks every running node for id.
func (l *Ledger) readAnswerFor(ctx context.Context, c *Cluster, id string, acked []ackRec) readAnswer {
	why, ok, refusedOnly := l.readable(ctx, c, id, acked)
	return readAnswer{why: why, ok: ok, refusedOnly: refusedOnly}
}

// readable asks every running node for id once; it is satisfied by the first answer that is
// the latest acknowledged write of id or a write that came after it. Another client's write
// counts as "since" only when that write was itself acknowledged after, in the ledger's
// record order; a document older than the latest ack is a lost write.
func (l *Ledger) readable(ctx context.Context, c *Cluster, id string, acked []ackRec) (why string, ok, refusedOnly bool) {
	latest := acked[len(acked)-1]
	var answers []string
	answered := false // a node gave a document or NOT_FOUND, so it did not only refuse
	note := func(msg string) { answers = append(answers, msg) }
	for _, via := range c.Running() {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		doc, err := c.Node(via).Get(readCtx, l.opts.DB, l.opts.Bucket, id)
		cancel()
		if err != nil {
			var opErr *cluster.Error
			if errors.As(err, &opErr) {
				answer := opErr.Code.String()
				if opErr.Code == cluster.CodeNotFound {
					answered = true
					answer = "not found"
				}
				note(fmt.Sprintf("a read through %s answered: %s (%v)", via, answer, err))
				continue
			}
			note(fmt.Sprintf("a read through %s answered: %v", via, err))
			continue
		}
		answered = true
		body := bson.Raw(doc.Body)
		seq, ok := body.Lookup("seq").AsInt64OK()
		if !ok {
			note(fmt.Sprintf("the document read through %s has no numeric seq", via))
			continue
		}
		// A document with no name field cannot say whose seq it carries, so it can neither
		// reflect nor follow an ack: it is reported as not yet readable, not guessed at and
		// not allowed to panic the judge.
		writer, named := body.Lookup("name").StringValueOK()
		if !named {
			note(fmt.Sprintf("the document read through %s has no name field, so its writer cannot be judged", via))
			continue
		}
		if !reflectsOrFollows(acked, writer, seq) {
			note(fmt.Sprintf("a read through %s holds seq %d of %q, older than the latest acknowledged write (client %q seq %d)", via, seq, writer, latest.Client, latest.Seq))
			continue
		}
		return "", true, false
	}
	if len(answers) == 0 {
		return "no node is running", false, false
	}
	return strings.Join(answers, "; and "), false, !answered
}

// reflectsOrFollows says the document (writer, seq) is the latest acked write of its id or
// came after it. A document no ack names was never acknowledged: it counts as later only
// when its writer's own acks are all below it.
func reflectsOrFollows(acked []ackRec, writer string, seq int64) bool {
	matched, highest := -1, int64(-1)
	for i, rec := range acked {
		if rec.Client != writer {
			continue
		}
		highest = max(highest, rec.Seq)
		if rec.Seq == seq {
			matched = i
		}
	}
	if matched >= 0 {
		return matched == len(acked)-1
	}
	return seq > highest
}

// checkMonotone is I2 offline: it replays the acks and observations in the order they were
// recorded through the same state the online check uses.
//
// Precondition: the reads of one client name come from one goroutine (one goroutine per
// client), so their record order is the order the client saw them; two goroutines sharing a
// client name can record a later read first and the check would report a regression that
// never happened.
//
// An id in lost is skipped, as I1 skips it: its latest ack was declared discarded by a
// failover, so an older read or NOT_FOUND of it afterwards is the declared loss, not a regression.
func (s ledgerSnapshot) checkMonotone(lost map[string]string) Verdict {
	type step struct {
		order int
		ack   *ackRec
		obs   *obsRec
	}
	steps := make([]step, 0, len(s.acks)+len(s.obs))
	for i := range s.acks {
		if _, declared := lost[s.acks[i].ID]; !declared {
			steps = append(steps, step{order: s.acks[i].order, ack: &s.acks[i]})
		}
	}
	for i := range s.obs {
		if _, declared := lost[s.obs[i].ID]; !declared {
			steps = append(steps, step{order: s.obs[i].order, obs: &s.obs[i]})
		}
	}
	slices.SortFunc(steps, func(a, b step) int { return a.order - b.order })
	state := newMonotoneState()
	var problems, excused []string
	var after *Event
	for _, st := range steps {
		if st.ack != nil {
			state.ack(st.ack.Ack)
			continue
		}
		detail, prev := state.read(st.obs.Obs)
		if detail == "" {
			continue
		}
		if excuse := s.ledger.lostWithItsServer(prev, st.obs.Obs, s.acks); excuse != "" {
			excused = append(excused, detail+"; excused: "+excuse)
			continue
		}
		if after == nil {
			after = s.eventBefore(st.obs.events)
		}
		problems = append(problems, detail)
	}
	verdict := verdictOf(InvReadsMonotone, problems, after)
	verdict.Excused = excused
	return verdict
}

// monotoneState is what I2 remembers. Seq is a per-writer counter, so served reads compare per
// client, id and writer. A served read followed by NOT_FOUND is a stale read, and so is a read
// of the client's own writes below a seq the client holds an applied ack for: the spec promises
// "no stale read" at a handoff (entry-ring-write-path-and-replication, HANDOFF_READY: "B is
// current (no missed write) and A has stopped ordering and answering"). An applied_degraded ack
// promises less and is not used. A run
// with cluster.stale_reads on promises arbitrarily old answers and must not use this check.
type monotoneState struct {
	last   map[[3]string]Obs
	served map[[2]string]Obs
	own    map[[2]string]int64
}

func newMonotoneState() monotoneState {
	return monotoneState{last: map[[3]string]Obs{}, served: map[[2]string]Obs{}, own: map[[2]string]int64{}}
}

func (m *monotoneState) ack(a Ack) {
	// Only an ack that reached a majority of the copies promises the client its own write
	// survives a failover; a concern-one ack is applied on the owner alone and may be
	// discarded, so a later older read is not a regression.
	if a.Outcome != machine.OutcomeApplied || a.Copies < majority(a.RF) {
		return
	}
	key := [2]string{a.Client, a.ID}
	m.own[key] = max(m.own[key], a.Seq)
}

// read records o and returns what went backwards, or "" when nothing did, and the earlier read
// it went backwards from (zero for a read below the client's own applied ack, which has none).
func (m *monotoneState) read(o Obs) (string, Obs) {
	idKey := [2]string{o.Client, o.ID}
	if o.Code == cluster.CodeNotFound {
		if prev, seen := m.served[idKey]; seen {
			return fmt.Sprintf("client %q read %s as NOT_FOUND through %s after reading seq %d of %q through %s (served by %s)",
				o.Client, o.ID, o.Via, prev.Seq, prev.Writer, prev.Via, prev.ServedBy), prev
		}
		return "", Obs{}
	}
	if o.Code != 0 || o.Seq < 0 {
		return "", Obs{}
	}
	var detail string
	var from Obs
	key := [3]string{o.Client, o.ID, o.Writer}
	if prev, seen := m.last[key]; seen && o.Seq < prev.Seq {
		from = prev
		detail = fmt.Sprintf("client %q read %s at seq %d through %s (served by %s) after reading seq %d through %s (served by %s)",
			o.Client, o.ID, o.Seq, o.Via, o.ServedBy, prev.Seq, prev.Via, prev.ServedBy)
	} else if acked := m.own[idKey]; o.Writer == o.Client && o.Seq < acked {
		detail = fmt.Sprintf("client %q read its own write %s at seq %d through %s (served by %s) after an applied ack of seq %d",
			o.Client, o.ID, o.Seq, o.Via, o.ServedBy, acked)
	}
	m.last[key] = o
	m.served[idKey] = o
	return detail, from
}

// checkOneTail is I3. Two owners acknowledging one id at one epoch are two tails; and no
// node may hold a position from an epoch the cluster had not committed when it was sampled.
func (s ledgerSnapshot) checkOneTail() Verdict {
	type slot struct {
		id    string
		epoch uint64
	}
	owners := map[slot][]string{}
	var problems []string
	var after *Event
	for _, rec := range s.acks {
		if rec.ServedBy == "" {
			continue
		}
		key := slot{rec.ID, rec.Pos.Epoch}
		if !slices.Contains(owners[key], rec.ServedBy) {
			owners[key] = append(owners[key], rec.ServedBy)
			if len(owners[key]) == 2 {
				if after == nil {
					after = s.eventBefore(rec.events)
				}
				problems = append(problems, fmt.Sprintf("id %s was acknowledged at epoch %d by two owners (%s), so the pair has two tails", rec.ID, rec.Pos.Epoch, strings.Join(owners[key], " and ")))
			}
		}
	}
	for i, event := range s.events {
		for node, pos := range event.Positions {
			if pos.Epoch > event.Epoch {
				if after == nil {
					after = s.eventBefore(i)
				}
				problems = append(problems, fmt.Sprintf("%s held position %d/%d at %q while the committed epoch was %d: a tail from an epoch nobody committed", node, pos.Epoch, pos.Seq, event.What, event.Epoch))
			}
		}
	}
	return verdictOf(InvOneTailPerPair, problems, after)
}

// majority is the copies a write concern of majority needs at replication factor rf.
func majority(rf uint8) uint8 { return rf/2 + 1 }

// copiesNeeded is the copies, owner included, a write that asked for level needs at
// replication factor rf. The zero level is the database default, which is majority.
func copiesNeeded(level machine.Concern, rf uint8) uint8 {
	switch level {
	case machine.ConcernOne:
		return 1
	case machine.ConcernAll:
		return rf
	default:
		return majority(rf)
	}
}

// checkVocabulary is I4: the outcome word agrees with the copies confirmed, and one request
// never has both an unknown and an applied answer. The threshold is the copies the write's
// own concern needs (Ack.Concern, copiesNeeded): a concern-one write answered applied with
// one copy is sound, and an applied ack at the default concern with fewer than a majority is
// not.
func (s ledgerSnapshot) checkVocabulary() Verdict {
	type request struct {
		client, id string
		seq        int64
	}
	applied, unknown := map[request]bool{}, map[request]bool{}
	var problems []string
	var after *Event
	flag := func(rec ackRec, format string, args ...any) {
		if after == nil {
			after = s.eventBefore(rec.events)
		}
		problems = append(problems, fmt.Sprintf(format, args...))
	}
	for _, rec := range s.acks {
		need := copiesNeeded(rec.Concern, rec.RF)
		req := request{rec.Client, rec.ID, rec.Seq}
		switch rec.Outcome {
		case machine.OutcomeApplied:
			applied[req] = true
			if rec.Copies < need {
				flag(rec, "%s answered applied with %d copies at RF %d, which needs %d", rec.ID, rec.Copies, rec.RF, need)
			}
		case machine.OutcomeAppliedDegraded:
			if rec.Copies < 1 || rec.Copies >= need {
				flag(rec, "%s answered applied_degraded with %d copies at RF %d, which needs at least 1 and fewer than %d", rec.ID, rec.Copies, rec.RF, need)
			}
		case machine.OutcomeUnknown:
			unknown[req] = true
		default:
			flag(rec, "%s was acknowledged with outcome %d, which is none of applied, applied_degraded or unknown", rec.ID, rec.Outcome)
		}
		if applied[req] && unknown[req] {
			flag(rec, "request %s seq %d of %q was answered both unknown and applied", rec.ID, rec.Seq, rec.Client)
		}
	}
	return verdictOf(InvAckVocabularySound, problems, after)
}

// checkRefusals is I5: a running node answers with a named code, and not forever. "Not forever"
// is a bound on how long one entry node refuses every request in a row, from the first refusal
// of the row to the latest (a refusal the client's own deadline produced counts at the time the
// request was asked), and any answer that shows the node served ends the row: a read that
// found its document or NOT_FOUND, DOCUMENT_EXISTS (the owner read the pair under a valid lease
// and said the insert's id is taken) and an applied or applied_degraded acknowledgement. An
// unknown outcome ends none: nothing says it was served. A fault that takes the node out of
// service (Ledger.FaultStopping) ends its row too, because the time a node is killed or stalled
// is not time it refused, and a node whose disk the schedule failed (Ledger.DiskFailed) starts
// no row until the disk is restored: it refuses because of the fault. Before BUG-0998 the bound
// was a count and only a read ended a row, so the refusals of separate faults were added up
// across every write between them.
func (s ledgerSnapshot) checkRefusals(bounds refusalBounds) Verdict {
	verdict, _ := s.judgeRefusals(bounds)
	return verdict
}

// judgeRefusals is checkRefusals, and also names the row that came nearest its bound, with
// the host slowness it was judged at; "" when no running node refused twice in a row.
func (s ledgerSnapshot) judgeRefusals(bounds refusalBounds) (Verdict, string) {
	var (
		nearest      string
		nearestShare float64
	)
	type row struct {
		since      time.Time
		sinceUsage hostslowness.Usage
		count      int
		flagged    bool
	}
	rows := map[string]*row{}
	served := s.servedAsks()
	// diskFailed is the nodes whose disk a fail-disk step has failed and not yet restored.
	diskFailed := map[string]bool{}
	var problems []string
	var after *Event
	// lastFault is when the schedule last applied or lifted a fault: a row is timed from it when
	// it is later than the row's first refusal. The bound is one fault's worth of refusing, and a
	// clients' call that waits for seconds leaves a row of two refusals that are far apart with
	// several faults between them, which is no evidence that the node refused for that long
	// (BUG-1075).
	var lastFault time.Time
	var lastFaultUsage hostslowness.Usage
	flag := func(rec obsRec, format string, args ...any) {
		if after == nil {
			after = s.eventBefore(rec.events)
		}
		problems = append(problems, fmt.Sprintf(format, args...))
	}
	// acks and obs are each in recorded order, and order is their shared counter; rec.events is
	// how many events had been recorded when the observation was.
	nextAck, nextEvent := 0, 0
	for _, rec := range s.obs {
		for ; nextEvent < rec.events && nextEvent < len(s.events); nextEvent++ {
			event := s.events[nextEvent]
			if !event.Sampled {
				lastFault, lastFaultUsage = event.At, event.usage
			}
			if event.Stops != "" {
				delete(rows, event.Stops)
			}
			if event.DiskFails != "" {
				diskFailed[event.DiskFails] = true
				delete(rows, event.DiskFails)
			}
			if event.DiskRestores != "" {
				delete(diskFailed, event.DiskRestores)
			}
		}
		for ; nextAck < len(s.acks) && s.acks[nextAck].order < rec.order; nextAck++ {
			if ack := s.acks[nextAck]; ack.Outcome != machine.OutcomeUnknown {
				delete(rows, ack.Via)
			}
		}
		if !isRefusal(rec.Obs) {
			delete(rows, rec.Via)
			continue
		}
		if !rec.ViaRunning {
			// The node was down for this request, so its row of refusals as a running node ended.
			delete(rows, rec.Via)
			continue
		}
		switch {
		case rec.Code == 0:
			flag(rec, "running node %s answered %q for %s with no code: a bare deadline or transport error", rec.Via, rec.Text, rec.ID)
		case !slices.Contains(namedRefusals, rec.Code):
			flag(rec, "running node %s answered %s for %s, which is not a refusal a fault may cause%s", rec.Via, rec.Code, rec.ID, quotedDetail(rec.Detail))
		}
		if diskFailed[rec.Via] {
			// The schedule failed this node's disk: refusing is what it must do until the disk is
			// back, so the time is not bounded, but the code above still had to be a named one.
			continue
		}
		// A refusal that came back because the client's deadline ran out counts where the
		// request was asked: the node was not serving then, and how long the client then
		// waited is the client's patience, not time the node chose to refuse for (BUG-1132).
		refusedAt := rec.At
		if rec.ClientGaveUp && !rec.Asked.IsZero() {
			refusedAt = rec.Asked
		}
		current := rows[rec.Via]
		if current == nil {
			current = &row{since: refusedAt, sinceUsage: rec.usage}
			rows[rec.Via] = current
		}
		current.count++
		from, fromUsage := current.since, current.sinceUsage
		if lastFault.After(from) {
			from, fromUsage = lastFault, lastFaultUsage
		}
		// A call through this node that was asked inside the row and served shows the node
		// served then, so the row of refusing every request starts no earlier than that ask.
		// It moves the start, never excuses the row: refusals that go on long after it are
		// still timed (BUG-1151). The host usage stays the row's own, a longer window that can
		// only stretch the slack less.
		if asked, ok := served.latestBefore(rec.Via, refusedAt); ok && asked.After(from) {
			from = asked
		}
		slowness := bounds.slowness(fromUsage, rec.usage)
		slack := refusalSlackFor(slowness)
		bound := bounds.maxRefusedFor
		if bound <= 0 {
			bound = refusalHold + slack
		}
		if rec.Code == cluster.CodeStopping {
			// A draining node refuses new writes until its copies are current, up to the whole drain.
			bound = max(bound, s.stopDrain+slack)
		}
		lasted := refusedAt.Sub(from)
		if share := float64(lasted) / float64(bound); current.count > 1 && share > nearestShare {
			nearestShare = share
			nearest = fmt.Sprintf("the row nearest its bound: %s refused every request for %s (%d in a row) of the %s allowed at host slowness %.3f; its latest answer was %s%s",
				rec.Via, lasted.Round(time.Millisecond), current.count, bound.Round(time.Millisecond), slowness, rec.Code, quotedDetail(rec.Detail))
		}
		if lasted > bound && !current.flagged {
			current.flagged = true
			flag(rec, "running node %s refused every request for %s (%d in a row), longer than %s", rec.Via, lasted.Round(time.Millisecond), current.count, bound)
		}
	}
	return verdictOf(InvRefusalsAreNamed, problems, after), nearest
}

// servedAsks is when each served call was asked, by entry node: acknowledged writes with a
// known outcome and served reads. A row is recorded in the order answers came back, so a call
// asked inside a row and served after the row's latest refusal is not yet seen when that
// refusal is judged. A row that opens at a gave-up call's asked time (BUG-1132) can then be
// called 3 s long by the next quick refusal while the other clients' calls, asked inside it,
// are still out and are later served (BUG-1151). Such a call shows the node did not refuse
// every request in the row before it was asked.
func (s ledgerSnapshot) servedAsks() servedAskTimes {
	asked := servedAskTimes{}
	for _, ack := range s.acks {
		if ack.Outcome != machine.OutcomeUnknown && !ack.Asked.IsZero() {
			asked[ack.Via] = append(asked[ack.Via], ack.Asked)
		}
	}
	for _, rec := range s.obs {
		if !isRefusal(rec.Obs) && !rec.Asked.IsZero() {
			asked[rec.Via] = append(asked[rec.Via], rec.Asked)
		}
	}
	return asked
}

// servedAskTimes is servedAsks's answer: the asked times of served calls, by entry node.
type servedAskTimes map[string][]time.Time

// latestBefore is the latest ask through via, before to, of a call that was served.
func (a servedAskTimes) latestBefore(via string, to time.Time) (time.Time, bool) {
	var latest time.Time
	for _, at := range a[via] {
		if at.Before(to) && at.After(latest) {
			latest = at
		}
	}
	return latest, !latest.IsZero()
}

// checkQuiescence waits for the nodes that hold the probe pair to agree on its position.
func (l *Ledger) checkQuiescence(ctx context.Context, c *Cluster, settle time.Duration) Verdict {
	if l.opts.ProbeID == "" {
		return Verdict{Name: InvQuiescenceConverge, OK: true, Detail: "no probe pair was named"}
	}
	deadline := time.Now().Add(settle)
	var detail string
	for {
		agreed, text := l.probeAgreement(ctx, c)
		if agreed {
			return Verdict{Name: InvQuiescenceConverge, OK: true}
		}
		detail = text
		if ctx.Err() != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	l.mu.Lock()
	after := eventBefore(l.events, len(l.events))
	l.mu.Unlock()
	return Verdict{Name: InvQuiescenceConverge, Detail: detail, Problems: []string{detail}, After: after}
}

func (l *Ledger) probeAgreement(ctx context.Context, c *Cluster) (bool, string) {
	running := c.Running()
	if len(running) == 0 {
		return false, "no node is running"
	}
	_, copies, err := c.Node(running[0]).Owner(ctx, l.opts.DB, l.opts.Bucket, l.opts.ProbeID)
	if err != nil {
		return false, fmt.Sprintf("placing the probe %s: %v", l.opts.ProbeID, err)
	}
	positions := map[string]cluster.Position{}
	for _, id := range running {
		if !slices.Contains(copies, id) {
			continue
		}
		pos, err := c.Node(id).PairPosition(ctx, l.opts.DB, l.opts.Bucket, l.opts.ProbeID)
		if err != nil {
			return false, fmt.Sprintf("reading the probe position on %s: %v", id, err)
		}
		positions[id] = pos
	}
	var first *cluster.Position
	for _, pos := range positions {
		if first == nil {
			first = &pos
		} else if *first != pos {
			return false, fmt.Sprintf("the nodes holding the probe pair disagree: %v", positions)
		}
	}
	return true, ""
}

// excusedLines prints the declared loss set, one line per id, sorted.
func excusedLines(snap ledgerSnapshot, declared map[string]string) []string {
	ids := make([]string, 0, len(declared))
	for id := range declared {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	lines := make([]string, 0, len(ids))
	for _, id := range ids {
		var found *ackRec
		for i := range snap.acks {
			if snap.acks[i].ID == id {
				found = &snap.acks[i]
			}
		}
		if found == nil {
			lines = append(lines, fmt.Sprintf("%s: never acked; excused: %s", id, declared[id]))
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: acked %s/%d via %s at %s; excused: %s", id, found.Outcome, found.Copies, found.Via, found.At.Format(time.RFC3339Nano), declared[id]))
	}
	return lines
}

// logRun prints the schedule, the verdicts and the loss set once, even when all is well.
func (l *Ledger) logRun(snap ledgerSnapshot, verdicts []Verdict, excused, present []string) {
	var out strings.Builder
	out.WriteString("ledger schedule:")
	for _, event := range snap.events {
		kind := "fault"
		if event.Sampled {
			kind = "note"
		}
		fmt.Fprintf(&out, "\n  %s %s %q epoch %d state_seq %d", event.At.Format("15:04:05.000"), kind, event.What, event.Epoch, event.StateSeq)
	}
	out.WriteString("\nledger verdicts:")
	for _, v := range verdicts {
		status := "ok"
		if !v.OK {
			status = "VIOLATED: " + v.Detail
			if v.After != nil {
				status += fmt.Sprintf(" (after %q)", v.After.What)
			}
		}
		fmt.Fprintf(&out, "\n  %s: %s", v.Name, status)
	}
	if len(excused) > 0 {
		out.WriteString("\nledger declared loss set:\n  " + strings.Join(excused, "\n  "))
	}
	for _, v := range verdicts {
		if len(v.Findings) > 0 {
			out.WriteString("\nledger findings (" + v.Name + " passed):\n  " + strings.Join(v.Findings, "\n  "))
		}
	}
	if len(present) > 0 {
		out.WriteString("\nledger declared ids that are present anyway:\n  " + strings.Join(present, "\n  "))
	}
	l.tb.Logf("%s", out.String())
}

// quotedDetail is the words of a refusal as the tail of a violation line, empty when the
// refusal carried none.
func quotedDetail(detail string) string {
	if detail == "" {
		return ""
	}
	return ": " + detail
}
