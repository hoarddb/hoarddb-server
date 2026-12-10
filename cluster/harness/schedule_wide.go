package harness

// The compound steps of the wide schedule (fault-schedule-a): restart every member together,
// restart every member in turn, and restart one and give it DDL at once. Each runs on a calm
// cluster (the generator draws it only then) and returns the cluster to calm, so the checks
// after the run judge what the step did to acknowledged writes and DDL, never a leftover fault.

import (
	"context"
	"errors"
	"fmt"
	"regexp"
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
// alter was acknowledged too, the field added to it.
type ddlRecord struct {
	bucket, addedField, step, via string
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
	r.ddls = append(r.ddls, record)
}

// connectToPattern finds the member a refusal sends a statement to.
var connectToPattern = regexp.MustCompile(`Connect to (\S+) and run it there`)

// retryDDL sends statement through member id first. An alter that rewrites a declaration another
// member owns is refused with "Connect to <member> and run it there" (it cannot be forwarded), so
// the repeat goes through that member, the way a client told to connect elsewhere does.
func (r *runner) retryDDL(id, statement string, send func(context.Context, *wire.Node) error) bool {
	r.t.Helper()
	deadline := time.Now().Add(ddlAttemptWindow)
	var last error
	via := id
	// answers keeps the first refusal each member gave, in order, so a finding shows every member's answer.
	var answers []string
	for attempt := 0; ; attempt++ {
		sentTo := via
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		if node, up := r.c.nodeIfRunning(via); up {
			last = send(ctx, node)
		} else {
			last = fmt.Errorf("node %s is not running", via)
		}
		cancel()
		if last == nil {
			r.l.Fault(statement + " via " + via + ": acknowledged")
			return true
		}
		if line := sentTo + ": " + last.Error(); !slices.Contains(answers, line) {
			answers = append(answers, line)
		}
		if owner := connectToPattern.FindStringSubmatch(last.Error()); owner != nil && owner[1] != sentTo && time.Now().Before(deadline) {
			via = owner[1]
			continue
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
	r.t.Errorf("finding: %q through %s right after its restart was not acknowledged within %s; the answers by member: %s (seed %d)", statement, id, ddlAttemptWindow, strings.Join(answers, " | "), r.s.Seed)
	return false
}

// verifyDDL is the audit's check of DDL: every acknowledged create, and every acknowledged
// added field, is described through every running member once the cluster has settled.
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
	for {
		problem := r.audit.describes(ctx, r.c, member, record)
		if problem == "" {
			return ""
		}
		if time.Now().After(deadline) || errors.Is(ctx.Err(), context.Canceled) {
			return fmt.Sprintf("acknowledged DDL on bucket %s (seed %d, %s; sent through %s): %s", record.bucket, r.s.Seed, record.step, record.via, problem)
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}
