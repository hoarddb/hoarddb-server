package harness

// The compound steps of the wide schedule (fault-schedule-a): restart every member together,
// restart every member in turn, and restart one and give it DDL at once. Each runs on a calm
// cluster (the generator draws it only then) and returns the cluster to calm, so the checks
// after the run judge what the step did to acknowledged writes and DDL, never a leftover fault.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// DDLName is the Verdict name of the check of acknowledged DDL.
const DDLName = "acknowledged-ddl-visible"

// ddlAttemptWindow is how long a DDL right after a restart is sent again on a refusal that says
// to retry. A refusal that lasts longer than the window is a finding.
const ddlAttemptWindow = 30 * time.Second

// ddlRecord is one acknowledged DDL: a bucket created through a restarted member and, when the
// alter was acknowledged too, the field added to it. A later step may drop the bucket through
// another member; droppedVia is that member once the drop was acknowledged.
type ddlRecord struct {
	bucket, addedField, step, via string
	droppedVia, droppedStep       string
}

func (r *runner) applyCompound(st Step) {
	switch st.Kind {
	case StepRestartAll:
		r.restartAll(st)
	case StepRollingRestart:
		for _, id := range st.Nodes {
			r.takeDown(id, st.Graceful)
			r.bringBack(id, st.String())
		}
	case StepRestartDDL:
		id := st.Nodes[0]
		r.takeDown(id, false)
		r.c.restartWhile(id, r.liftDue)
		r.markRunning(id)
		// The DDL goes in before the run waits for the member to be active again: that wait
		// is what a step that only restarts does, and the gap after it is where a restart's
		// hold or a stale view would be hidden.
		r.runDDL(id, st.String())
		r.awaitActive(st.String())
		r.l.Note(r.c, "after "+st.String())
	}
}

// takeDown stops one member, gracefully (a leader hands over) or by killing it.
func (r *runner) takeDown(id string, graceful bool) {
	what := "kill " + id
	if graceful {
		what = "stop " + id
	}
	r.l.FaultStopping(what, id)
	r.stopMember(id, graceful)
}

// stopMember is takeDown without the ledger record, for a step that recorded its own. A graceful stop
// tells the member watch how the drain ended, at the time Stop returned and not the time it began:
// an acknowledgement in flight during the drain is later than the start, and with that time it would
// be judged after the stop and keep the excuse a drained stop removes.
func (r *runner) stopMember(id string, graceful bool) {
	r.setAvailable(id, false)
	r.mu.Lock()
	r.kills = append(r.kills, killRecord{node: id, at: time.Now()})
	r.killedNow[id] = true
	r.mu.Unlock()
	if !graceful {
		r.c.Kill(id)
		return
	}
	r.c.Stop(id)
	result := r.c.StopDrainResult(id)
	if r.watch != nil {
		r.watch.NoteStop(id, result.Returned, result.Drained)
	}
}

func (r *runner) markRunning(id string) {
	r.mu.Lock()
	delete(r.killedNow, id)
	r.mu.Unlock()
	r.setAvailable(id, true)
}

// bringBack restarts one member and waits until it is committed active again.
func (r *runner) bringBack(id, step string) {
	r.c.restartWhile(id, r.liftDue)
	r.markRunning(id)
	r.awaitActive(step)
	r.l.Note(r.c, "after "+step)
}

// restartAll kills every member with no restart between, then reopens them together: a power
// loss of the whole ring. Until a majority is back nothing is acknowledged, so what a client
// was told before the loss is all the audit has to judge.
func (r *runner) restartAll(st Step) {
	for _, id := range st.Nodes {
		r.takeDown(id, false)
	}
	for _, id := range st.Nodes {
		r.c.reopen(id)
	}
	r.c.awaitConvergedWhile(30*time.Second, r.liftDue)
	r.c.awaitLeasesWhile(30*time.Second, r.liftDue)
	for _, id := range st.Nodes {
		r.markRunning(id)
	}
	r.awaitActive(st.String())
	r.l.Note(r.c, "after "+st.String())
}

// runDDL creates a bucket through member id and adds a field to it, sending each again on a
// refusal that says to retry (a restarted member proves its copies have stopped first, BUG-0987).
// Only an acknowledged statement is recorded for the check; a statement still refused when the
// window ends is a finding.
func (r *runner) runDDL(id, step string) {
	r.t.Helper()
	number := r.ddlTried
	r.ddlTried++
	bucket := fmt.Sprintf("sched%d", number)
	created := r.retryDDL(id, "create bucket "+bucket, func(ctx context.Context, node *wire.Node) error {
		_, err := node.CreateBucket(ctx, r.audit.opts.DB, bucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "seq", Type: "int"})
		return err
	})
	if !created {
		return
	}
	record := ddlRecord{bucket: bucket, step: step, via: id}
	added := r.retryDDL(id, "alter bucket "+bucket+" add field extra", func(ctx context.Context, node *wire.Node) error {
		_, err := node.AlterBucket(ctx, r.audit.opts.DB, bucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: "extra", Type: "string"}}})
		return err
	})
	if added {
		record.addedField = "extra"
	}
	r.dropEarlier(id, step)
	r.ddls = append(r.ddls, record)
}

// dropEarlier drops the bucket the previous restart-ddl step created, through a member other than
// the one this step restarted: the next running member in the cluster's order, so the choice
// follows from the step's own draw and no seed's schedule changes. A drop writes documents that
// two members usually own between them, and neither need be the member it is sent to, so this is
// the statement that reaches the forward of a drop's steps while a member is coming back.
func (r *runner) dropEarlier(restarted, step string) {
	r.t.Helper()
	if len(r.ddls) == 0 {
		return
	}
	earlier := &r.ddls[len(r.ddls)-1]
	if earlier.droppedVia != "" {
		return
	}
	ids := r.c.IDs()
	via := ""
	for offset := 1; offset < len(ids) && via == ""; offset++ {
		candidate := ids[(slices.Index(ids, restarted)+offset)%len(ids)]
		if _, up := r.c.nodeIfRunning(candidate); up {
			via = candidate
		}
	}
	if via == "" {
		return
	}
	// A drop whose answer was lost and that is sent again finds the bucket gone: that is the drop
	// acknowledged. On the first attempt it would be an acknowledged create that is not there.
	sent := false
	dropped := r.retryDDL(via, "drop bucket "+earlier.bucket, func(ctx context.Context, node *wire.Node) error {
		_, err := node.StartDropBucket(ctx, r.audit.opts.DB, earlier.bucket)
		var refusal *cluster.Error
		if sent && errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound {
			return nil
		}
		sent = true
		return err
	})
	if dropped {
		earlier.droppedVia, earlier.droppedStep = via, step
	}
}

// retryDDL sends statement through member id until it is acknowledged or its window ends. A
// statement that rewrites a declaration another member owns is sent on to that member by the one
// it reached, so the repeat stays on id, as a client's does.
func (r *runner) retryDDL(id, statement string, send func(context.Context, *wire.Node) error) bool {
	r.t.Helper()
	deadline := time.Now().Add(ddlAttemptWindow)
	var last error
	// answers keeps each distinct refusal, in order, so a finding shows how the answer changed.
	var answers []string
	for {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		if node, up := r.c.nodeIfRunning(id); up {
			last = send(ctx, node)
		} else {
			last = fmt.Errorf("node %s is not running", id)
		}
		cancel()
		if last == nil {
			r.l.Fault(statement + " via " + id + ": acknowledged")
			return true
		}
		if !slices.Contains(answers, last.Error()) {
			answers = append(answers, last.Error())
		}
		var refusal *cluster.Error
		// A member right after its restart can be a membership round behind the cluster and refuse
		// with STALE_EPOCH; the wire contract has a client send the statement again after a refresh
		// (clients/handbook/wire.md: a client sends the statement again after a refresh), so this one
		// does too. The same member is committed down until the leader activates it again, and a
		// declaration slot it alone holds (replication factor 1) answers DECL_UNAVAILABLE until then,
		// which the contract also has a client retry ("yes, in a few seconds"): giving up on the first
		// one reported a refusal as lasting the whole window after a single answer (BUG-1055).
		resendable := errors.As(last, &refusal) && (refusal.Code == cluster.CodeUnavailable || refusal.Code == cluster.CodeStaleEpoch || refusal.Code == cluster.CodeDeclUnavailable)
		if (!resendable && !IsTransientRefusal(last)) || time.Now().After(deadline) {
			break
		}
		r.liftDue()
		// sleep-lint:allow retry backoff inside a loop bounded by ddlAttemptWindow; each attempt lifts any fault whose hold has run out
		time.Sleep(250 * time.Millisecond)
	}
	r.l.Fault(statement + " via " + id + ": refused")
	r.t.Errorf("finding: %q through %s right after a restart was not acknowledged within %s; its answers: %s (seed %d)", statement, id, ddlAttemptWindow, strings.Join(answers, " | "), r.s.Seed)
	return false
}

// verifyDDL is the audit's check of DDL: every acknowledged create, and every acknowledged
// added field, is described through every running member once the cluster has settled. A bucket
// whose drop was acknowledged is checked the other way: no member holds its declaration, and once
// the sweep loops have settled none holds its reverse-index document, so its id is freed.
func (r *runner) verifyDDL(ctx context.Context, settle time.Duration) Verdict {
	records := slices.Clone(r.ddls)
	deadline := time.Now().Add(settle)
	var problems []string
	for _, record := range records {
		for _, member := range r.c.Running() {
			if problem := r.settleDDL(ctx, member, record, deadline); problem != "" {
				problems = append(problems, problem)
			}
		}
	}
	verdict := Verdict{Name: DDLName, OK: len(problems) == 0, Problems: problems}
	verdict.Detail = fmt.Sprintf("%d acknowledged DDL buckets described through every member", len(records))
	if len(problems) > 0 {
		verdict.Detail = fmt.Sprintf("%v", problems)
	}
	return verdict
}

func (r *runner) settleDDL(ctx context.Context, member string, record ddlRecord, deadline time.Time) string {
	problem := settleCheck(ctx, deadline, func() (string, error) {
		if record.droppedVia != "" {
			return r.audit.freed(ctx, r.c, member, record)
		}
		return r.audit.describes(ctx, r.c, member, record)
	})
	if problem == "" {
		return ""
	}
	if record.droppedVia != "" {
		return fmt.Sprintf("acknowledged drop of bucket %s (seed %d, %s; sent through %s): %s", record.bucket, r.s.Seed, record.droppedStep, record.droppedVia, problem)
	}
	return fmt.Sprintf("acknowledged DDL on bucket %s (seed %d, %s; sent through %s): %s", record.bucket, r.s.Seed, record.step, record.via, problem)
}

// ddlHeldGrace is how long past the shared deadline a check still retries an UNAVAILABLE
// refusal. A restarted member holds each pair at its first use until its copies are proved
// stopped (P1's stop bound, 2.1 s, counted from boot) and every live copy has answered, so a
// member first read after the deadline meets a hold that the product clears within this (BUG-1139).
const ddlHeldGrace = 5 * time.Second

// settleCheck runs check until it reports no problem or deadline has passed, and returns the
// last problem, or "" once check passed. check returns the refusal behind its problem, if any.
// Past the deadline a named, retryable UNAVAILABLE refusal is retried for ddlHeldGrace from the
// first one seen there; any other problem is judged on that read.
func settleCheck(ctx context.Context, deadline time.Time, check func() (string, error)) string {
	var heldUntil time.Time
	for {
		problem, refusal := check()
		if problem == "" {
			return ""
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return problem
		}
		if now := time.Now(); now.After(deadline) {
			var coded *cluster.Error
			if !errors.As(refusal, &coded) || coded.Code != cluster.CodeUnavailable {
				return problem
			}
			if heldUntil.IsZero() {
				heldUntil = now.Add(ddlHeldGrace)
			}
			if now.After(heldUntil) {
				return problem
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}
