package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// The tests in this file cover the same-document group commit of the RF 1 owner write path: a write whose
// document has a pending (appended, not applied) write on the pair is decided on the pending state, the store
// as it will be once every pending write has applied, and joins the same group commit instead of waiting for
// the pending list to drain. Most of them compare the pipelined writer with a serial reference: the same
// writes sent one at a time to a second writer, which never has a pending write and so never decides on
// anything but its committed store.

// The fields of the fixture's bucket besides Name (2).
const (
	gcCount  uint16 = 5
	gcQueue  uint16 = 10
	gcStack  uint16 = 11
	gcRanked uint16 = 12
	gcTable  uint16 = 13
	gcTree   uint16 = 14
)

// gcNow is the owner's wall clock in these tests: fixed, so the reference and the pipelined writer stamp the
// same instant however many ordering attempts each makes.
const gcNow int64 = 1_700_000_000_000

// gcEngines declares the store fields of the fixture's bucket.
type gcEngines map[uint16]store.FieldEngine

func (e gcEngines) FieldEngine(_, _ uint64, fieldID uint16) (store.FieldEngine, error) {
	engine, declared := e[fieldID]
	if !declared {
		return 0, errUndeclaredField
	}
	return engine, nil
}

// newGroupCommitFixture is a one-member cluster (RF 1, so the pipelined path) whose bucket has a scalar Count and
// one store field of every ordered and keyed type, over a real WAL and a real Badger that the dedupe reader
// reads too.
func newGroupCommitFixture(t *testing.T) *fixture {
	t.Helper()
	return newGroupCommitFixtureOn(t, nil, 0)
}

// gcWideFirst is the id of the first of the extra int fields a wide fixture declares.
const gcWideFirst uint16 = 100

// newGroupCommitFixtureOn is newGroupCommitFixture over the given Badger store (nil keeps the fixture's own)
// with wide more int fields declared from gcWideFirst on, for the tests that need a small store or a document
// of many keys.
func newGroupCommitFixtureOn(t *testing.T, kv *storage.BadgerKV, wide int) *fixture {
	t.Helper()
	fx := newFixture(t)
	if kv != nil {
		fx.kv = &failKV{BadgerKV: kv}
	}
	table := &fx.schema.decl.Fields
	table.Entries = append(table.Entries,
		machine.FieldEntry{ID: gcCount, Type: "int", Name: "Count"},
		machine.FieldEntry{ID: gcQueue, Type: "fifoStore", Name: "Queue"},
		machine.FieldEntry{ID: gcStack, Type: "lifoStore", Name: "Stack"},
		machine.FieldEntry{ID: gcRanked, Type: "heapStore", Name: "Ranked"},
		machine.FieldEntry{ID: gcTable, Type: "hashStore", Name: "Table"},
		machine.FieldEntry{ID: gcTree, Type: "btreeStore", Name: "Tree"})
	table.NextFieldID = gcTree + 1
	for i := range wide {
		id := gcWideFirst + uint16(i)
		table.Entries = append(table.Entries, machine.FieldEntry{ID: id, Type: "int", Name: fmt.Sprintf("W%d", i)})
		table.NextFieldID = id + 1
	}
	engines := gcEngines{gcQueue: store.FieldFIFO, gcStack: store.FieldLIFO, gcRanked: store.FieldHeap, gcTable: store.FieldHash, gcTree: store.FieldBTree}
	fx.w = NewWriter(WriterConfig{
		Topology: fx.topo, Pairs: fx.pairs, Log: fx.wal, KV: fx.kv,
		Applier: NewDocumentApplier(fx.kv, nil).WithFieldEngines(engines).WithResultCap(1024),
		Clock:   fixedClock{}, Lease: fx.lease, Dedupe: NewKVDedupeReader(fx.kv), Schema: fx.schema, Replication: fx.repl,
		WCTimeout: time.Second, DedupeWindow: machine.WindowConfig{Window: 8192, MaxResult: 1024},
		WallMillis: func() int64 { return gcNow },
	})
	fx.requirePipelined(t)
	return fx
}

// gcStep is one write of a script.
type gcStep struct {
	name string
	op   cluster.Op
	id   [16]byte
	sink ClaimSink
}

func (s gcStep) request() WriteRequest {
	return WriteRequest{Slot: testSlot, DBID: testDB, Op: s.op, RequestID: s.id, Deadline: 10 * time.Second, ClaimSink: s.sink}
}

// gcResult is one write's answer in a form two writers can be compared by.
type gcResult struct {
	summary string
	// admitted says the write took a new position.
	admitted bool
}

func gcResultOf(answer WriteAnswer, err error) gcResult {
	var coded *cluster.Error
	switch {
	case errors.Is(err, errRequestIDReused):
		return gcResult{summary: "request id reused"}
	case errors.As(err, &coded):
		return gcResult{summary: fmt.Sprintf("refused with code %d", coded.Code)}
	case err != nil:
		return gcResult{summary: "error: " + err.Error()}
	}
	return gcResult{
		summary: fmt.Sprintf("outcome %d at %s, deduped %t, not applied %t on field %d, held %t, forward %t, apply failure %t, result %x",
			answer.Outcome, answer.Pos, answer.Deduped, answer.NotApplied, answer.GuardField, answer.Held, answer.Forward, answer.ApplyFailure != nil, answer.Result),
		admitted: !answer.Deduped && !answer.NotApplied && !answer.Held && !answer.Forward,
	}
}

// gcScript numbers the request ids of a script's steps.
type gcScript struct {
	t     *testing.T
	group byte
	steps []gcStep
}

func (s *gcScript) add(name string, op cluster.Op) *gcStep {
	id := [16]byte{0xA7, s.group}
	binary.BigEndian.PutUint64(id[8:], uint64(len(s.steps)+1))
	s.steps = append(s.steps, gcStep{name: name, op: op, id: id})
	return &s.steps[len(s.steps)-1]
}

func gcBase(id string) cluster.Op {
	return cluster.Op{BucketID: testBucket, DeclVersion: testSeen, SchemaVersionSeen: testSeen, EncID: u30iEncode(id)}
}

func gcElement(t testing.TB, label string) []byte {
	t.Helper()
	return u63Doc(t, bson.D{{Key: "v", Value: label}})
}

func gcVerb(t testing.TB, id string, field uint16, verb byte, arg []byte, err error) cluster.Op {
	t.Helper()
	if err != nil {
		t.Fatalf("encoding the arg of verb %d: %v", verb, err)
	}
	op := gcBase(id)
	op.Class, op.Fields = cluster.OpStoreVerb, []cluster.FieldOp{{FieldID: field, Verb: verb, Value: arg}}
	return op
}

func (s *gcScript) insert(id string) *gcStep { return s.add("insert "+id, insertOp(id)) }

func (s *gcScript) upsert(id, name string) *gcStep {
	op := insertOp(id)
	op.Class, op.Fields = cluster.OpUpsert, []cluster.FieldOp{{FieldID: 2, Value: guardString(name)}}
	return s.add("upsert "+id+" "+name, op)
}

func (s *gcScript) delete(id string) *gcStep {
	return s.add("delete "+id, guardedDelete(s.t, id, nil))
}

func (s *gcScript) setCount(id string, count int32) *gcStep {
	return s.add(fmt.Sprintf("set %s.Count %d", id, count), guardedUpdate(s.t, id, nil, setField(gcCount, guardInt32(count))))
}

// unsetCount removes the Count field of the document, so a later guard on Count meets an absent field.
func (s *gcScript) unsetCount(id string) *gcStep {
	return s.add(fmt.Sprintf("unset %s.Count", id), guardedUpdate(s.t, id, nil, cluster.FieldOp{FieldID: gcCount, OpCode: cluster.UpdateUnset}))
}

// casCount is "if Count is from, set it to to".
func (s *gcScript) casCount(id string, from, to int32) *gcStep {
	guard := []cluster.GuardTerm{{FieldID: gcCount, Value: guardInt32(from)}}
	return s.add(fmt.Sprintf("if %s.Count is %d set %d", id, from, to), guardedUpdate(s.t, id, guard, setField(gcCount, guardInt32(to))))
}

func (s *gcScript) push(id string, field uint16, label string) *gcStep {
	arg, err := encodeElementArg(gcElement(s.t, label))
	return s.add(fmt.Sprintf("push %s.%d %s", id, field, label), gcVerb(s.t, id, field, cluster.VerbPush, arg, err))
}

func (s *gcScript) heapPush(id string, priority int64, entry, label string) *gcStep {
	arg, err := encodeHeapPushArg(priority, entry, gcElement(s.t, label))
	return s.add(fmt.Sprintf("push %s.Ranked %s at %d", id, entry, priority), gcVerb(s.t, id, gcRanked, cluster.VerbPush, arg, err))
}

func (s *gcScript) pop(id string, field uint16) *gcStep {
	return s.add(fmt.Sprintf("pop %s.%d", id, field), gcVerb(s.t, id, field, cluster.VerbPop, nil, nil))
}

func (s *gcScript) popN(id string, field uint16, n int) *gcStep {
	arg, err := encodePopArg(n)
	return s.add(fmt.Sprintf("pop %d of %s.%d", n, id, field), gcVerb(s.t, id, field, cluster.VerbPop, arg, err))
}

func (s *gcScript) put(id string, field uint16, key, label string) *gcStep {
	arg, err := encodePutArg(key, gcElement(s.t, label))
	return s.add(fmt.Sprintf("put %s.%d %s=%s", id, field, key, label), gcVerb(s.t, id, field, cluster.VerbPut, arg, err))
}

// inc adds amount to the number n of the element under key, creating it when absent, and asks for the element back.
func (s *gcScript) inc(id string, field uint16, key string, amount int32) *gcStep {
	arg, err := IncArg(key, u63Doc(s.t, bson.D{{Key: "n", Value: amount}}), true)
	return s.add(fmt.Sprintf("inc %s.%d %s by %d", id, field, key, amount), gcVerb(s.t, id, field, cluster.VerbInc, arg, err))
}

func (s *gcScript) take(id string, field uint16, key string) *gcStep {
	arg, err := encodeTakeKeyArg(key)
	return s.add(fmt.Sprintf("take %s.%d %s", id, field, key), gcVerb(s.t, id, field, cluster.VerbTake, arg, err))
}

func (s *gcScript) heapTake(id, entry string) *gcStep {
	arg, err := encodeTakeEntryArg(entry)
	return s.add(fmt.Sprintf("take %s.Ranked %s", id, entry), gcVerb(s.t, id, gcRanked, cluster.VerbTake, arg, err))
}

func (s *gcScript) claim(id string, sink ClaimSink) *gcStep {
	op := gcBase(id)
	op.Class, op.Fields, op.Count = cluster.OpClaim, []cluster.FieldOp{{FieldID: gcQueue}}, 1
	step := s.add("claim "+id+".Queue", op)
	step.sink = sink
	return step
}

// retry sends step i again under its own request id.
func (s *gcScript) retry(i int) *gcStep {
	s.steps = append(s.steps, s.steps[i])
	last := &s.steps[len(s.steps)-1]
	last.name = "retry of " + last.name
	return last
}

// gcDump is every key of the store with its value.
func gcDump(t testing.TB, kv storage.KV) map[string]string {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{})
	defer iter.Close()
	dump := map[string]string{}
	for iter.Seek(nil); iter.Valid(); iter.Next() {
		stored, err := iter.Value()
		if err != nil {
			t.Fatalf("reading key %x: %v", iter.Key(), err)
		}
		dump[string(iter.Key())] = string(stored)
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("walking the store: %v", err)
	}
	return dump
}

// gcRequireSameStore fails unless the two stores hold the same keys with the same values.
func gcRequireSameStore(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	var differing []string
	for key, stored := range want {
		if have, held := got[key]; !held {
			differing = append(differing, fmt.Sprintf("missing key %x", key))
		} else if have != stored {
			differing = append(differing, fmt.Sprintf("key %x holds %x, want %x", key, have, stored))
		}
	}
	for key := range got {
		if _, wanted := want[key]; !wanted {
			differing = append(differing, fmt.Sprintf("extra key %x", key))
		}
	}
	if len(differing) == 0 {
		return
	}
	sort.Strings(differing)
	t.Fatalf("%s: the store differs in %d keys (%d held, %d wanted), first: %s", what, len(differing), len(got), len(want), differing[0])
}

// gcSerial sends the steps one at a time to a writer of its own and returns each answer and the store they
// leave: what a pair with no write in flight decides.
func gcSerial(t *testing.T, steps []gcStep) ([]gcResult, map[string]string) {
	t.Helper()
	fx := newGroupCommitFixture(t)
	results := make([]gcResult, len(steps))
	for i, step := range steps {
		request := step.request()
		request.ClaimSink = nil
		results[i] = gcResultOf(fx.w.Write(context.Background(), request))
	}
	return results, gcDump(t, fx.kv)
}

// gcGate holds every flush of a fixture's log while it is held, and counts the flush rounds.
type gcGate struct {
	held   atomic.Pointer[chan struct{}]
	rounds atomic.Int64
}

func newGCGate(t *testing.T, fx *fixture) *gcGate {
	gate := &gcGate{}
	t.Cleanup(gate.release)
	fx.wal.SetFsyncHook(func() {
		gate.rounds.Add(1)
		if held := gate.held.Load(); held != nil {
			<-*held
		}
	})
	return gate
}

func (g *gcGate) hold() {
	held := make(chan struct{})
	g.held.Store(&held)
}

func (g *gcGate) release() {
	if held := g.held.Swap(nil); held != nil {
		close(*held)
	}
}

// gcRun sends the steps to fx in order, in flush windows: the flush is held, and a step the serial reference
// admitted must reach the log while every earlier write of its window is still pending. A step the reference
// did not admit ends the window, because a write that takes no position is answered from durable state: the
// flush is released, every outstanding write is answered, and the next window begins. endAfter also ends a
// window after step i. It returns each step's answer.
func gcRun(t *testing.T, fx *fixture, gate *gcGate, steps []gcStep, reference []gcResult, endAfter func(i int) bool) []gcResult {
	t.Helper()
	type outstanding struct {
		index int
		done  <-chan pairLockResult
	}
	results := make([]gcResult, len(steps))
	var window []outstanding
	logged := fx.wal.LastSequence()
	gate.hold()
	endWindow := func() {
		gate.release()
		for _, write := range window {
			got := fx.mustAnswer(t, write.done)
			results[write.index] = gcResultOf(got.answer, got.err)
		}
		window = window[:0]
		logged = fx.wal.LastSequence()
		gate.hold()
	}
	for i, step := range steps {
		done := make(chan pairLockResult, 1)
		go func() {
			answer, err := fx.w.Write(context.Background(), step.request())
			done <- pairLockResult{answer: answer, err: err}
		}()
		window = append(window, outstanding{index: i, done: done})
		if !reference[i].admitted {
			endWindow()
			continue
		}
		deadline := time.Now().Add(10 * time.Second)
		for fx.wal.LastSequence() < logged+1 {
			if time.Now().After(deadline) {
				gate.release()
				t.Fatalf("step %d (%s) did not reach the log while the %d writes before it in its window were pending: the serial reference admitted it (%s)",
					i, step.name, len(window)-1, reference[i].summary)
			}
			time.Sleep(time.Millisecond)
		}
		logged++
		if endAfter != nil && endAfter(i) {
			endWindow()
		}
	}
	endWindow()
	gate.release()
	return results
}

// gcRequireSameAnswers fails at the first step the two writers answered differently.
func gcRequireSameAnswers(t *testing.T, steps []gcStep, got, want []gcResult) {
	t.Helper()
	for i := range steps {
		if got[i].summary != want[i].summary {
			t.Fatalf("step %d (%s): the pipelined writer answered %q, the serial reference %q", i, steps[i].name, got[i].summary, want[i].summary)
		}
	}
}

// gcReplayed replays the log of fx into a writer and a store of its own and returns that store: the state a
// restart reaches from the log alone.
func gcReplayed(t *testing.T, fx *fixture) map[string]string {
	t.Helper()
	fresh := newGroupCommitFixture(t)
	replayer := cluster.NewReplayer(fx.wal.WAL, func(slot uint16, db uint64) cluster.Position {
		return fresh.pairs.Snapshot(slot, db).AppliedPos
	})
	if err := replayer.Replay(0, cluster.Position{}, fresh.w.Replay); err != nil {
		t.Fatalf("replaying the log into a fresh store: %v", err)
	}
	return gcDump(t, fresh.kv)
}

// gcCheckScript runs the script in one flush window per run of admitted steps and requires the answers, the
// store and the store a replay of the log reaches to equal the serial reference's.
func gcCheckScript(t *testing.T, script *gcScript) (*fixture, *gcGate) {
	t.Helper()
	reference, wantStore := gcSerial(t, script.steps)
	fx := newGroupCommitFixture(t)
	gate := newGCGate(t, fx)
	got := gcRun(t, fx, gate, script.steps, reference, nil)
	gcRequireSameAnswers(t, script.steps, got, reference)
	gcRequireSameStore(t, "after the script", gcDump(t, fx.kv), wantStore)
	gcRequireSameStore(t, "after a replay of the script's log", gcReplayed(t, fx), wantStore)
	return fx, gate
}

// TestSameDocumentWritesShareTheirFlushes: [FAIL-FIRST on the base]. An insert and 31 pushes to its queue, all
// to one document, are appended while the first flush is held: they take 2 flush rounds (the held one and the
// one that covers the rest), where a write that waits for the pending list to drain takes one round each, 32.
// Every push is applied in the order the pair assigned.
func TestSameDocumentWritesShareTheirFlushes(t *testing.T) {
	script := &gcScript{t: t, group: 1}
	script.insert("hot")
	const pushes = 31
	for i := range pushes {
		script.push("hot", gcQueue, fmt.Sprintf("m%02d", i))
	}
	_, gate := gcCheckScript(t, script)
	rounds := gate.rounds.Load()
	t.Logf("%d writes to one document took %d flush rounds", pushes+1, rounds)
	if rounds < 1 || rounds > 3 {
		t.Fatalf("%d writes to one document took %d flush rounds, want 1 to 3: more means they did not share a group commit, none that the flush hook is not counting", pushes+1, rounds)
	}
}

// TestAWriteIsDecidedOnThePendingWritesOfItsDocument: [FAIL-FIRST on the base]. Every write of the script is
// admitted only if it sees the writes pending before it: a push needs the pending insert, a pop and a take
// return what a pending push and put added, an insert needs the pending delete, and the pushes after it land
// in the new document. All of it is one flush window, and the answers and the store equal the serial ones.
func TestAWriteIsDecidedOnThePendingWritesOfItsDocument(t *testing.T) {
	script := &gcScript{t: t, group: 2}
	script.insert("d")
	script.push("d", gcQueue, "a")
	script.push("d", gcQueue, "b")
	script.pop("d", gcQueue)
	script.push("d", gcStack, "s1")
	script.push("d", gcStack, "s2")
	script.pop("d", gcStack)
	script.put("d", gcTable, "k", "v1")
	script.put("d", gcTable, "k", "v2")
	script.take("d", gcTable, "k")
	script.put("d", gcTree, "t", "x")
	script.inc("d", gcTree, "t", 2)
	script.inc("d", gcTree, "t", 3)
	script.inc("d", gcTable, "hits", 1)
	script.inc("d", gcTable, "hits", 1)
	script.heapPush("d", 5, "e1", "low")
	script.heapPush("d", 9, "e2", "high")
	script.pop("d", gcRanked)
	script.heapTake("d", "e1")
	script.setCount("d", 1)
	script.delete("d")
	script.insert("d")
	script.push("d", gcQueue, "c")
	script.popN("d", gcQueue, 2)
	fx, _ := gcCheckScript(t, script)
	if pair := fx.pairs.Snapshot(testSlot, testDB); pair.AppliedPos.Seq != uint64(len(script.steps)) || pair.Ordinal != uint64(len(script.steps)) {
		t.Fatalf("pair = %+v, want applied through %d with that ordinal", pair, len(script.steps))
	}
}

// TestAGuardedWriteJoinsBehindThePendingWriteItDependsOn: [FAIL-FIRST on the base]. Three compare-and-set
// updates of one counter, each guarded on the value the one before it sets, share one flush window; a fourth
// whose guard no longer holds takes no position and answers with the document the three left.
func TestAGuardedWriteJoinsBehindThePendingWriteItDependsOn(t *testing.T) {
	script := &gcScript{t: t, group: 3}
	script.insert("ctr")
	script.setCount("ctr", 0)
	script.casCount("ctr", 0, 1)
	script.casCount("ctr", 1, 2)
	script.casCount("ctr", 2, 3)
	script.casCount("ctr", 0, 9)
	fx, _ := gcCheckScript(t, script)
	if got := scalarInt32(t, fx.storedScalar("ctr", gcCount)); got != 3 {
		t.Fatalf("Count = %d after the three updates, want 3", got)
	}
}

// TestOtherDocumentsInterleaveWithAHotDocument: [FAIL-FIRST on the base]. Writes to a hot document and to four
// other documents of the pair alternate in one flush window: none waits for another, positions are dense in
// arrival order, and the store equals the serial one.
func TestOtherDocumentsInterleaveWithAHotDocument(t *testing.T) {
	script := &gcScript{t: t, group: 4}
	script.insert("hot")
	for i := range 12 {
		cold := fmt.Sprintf("cold%d", i%4)
		if i < 4 {
			script.insert(cold)
		} else {
			script.push(cold, gcQueue, fmt.Sprintf("c%d", i))
		}
		script.push("hot", gcQueue, fmt.Sprintf("h%d", i))
		script.put("hot", gcTable, "last", fmt.Sprintf("h%d", i))
	}
	fx, gate := gcCheckScript(t, script)
	for i, entry := range fx.logged() {
		_, _, pos, err := storage.DecodePositionKey(entry.Key)
		if err != nil {
			t.Fatal(err)
		}
		if pos.Seq != uint64(i+1) {
			t.Fatalf("log entry %d holds position %d, want %d: positions follow arrival order", i, pos.Seq, i+1)
		}
	}
	if rounds := gate.rounds.Load(); rounds < 1 || rounds > 3 {
		t.Fatalf("%d writes in one window took %d flush rounds, want 1 to 3", len(script.steps), rounds)
	}
}

// TestARefusalOnPendingWritesIsNotAnsweredBeforeTheirFlush: [GUARD: a refusal answered from the pending state].
// An insert is pending; a second insert of the same document cannot be told DOCUMENT_EXISTS until the first is
// durable and applied, because a pending write may still fail. It takes no position either way.
func TestARefusalOnPendingWritesIsNotAnsweredBeforeTheirFlush(t *testing.T) {
	fx := newGroupCommitFixture(t)
	gate := newGCGate(t, fx)
	script := &gcScript{t: t, group: 5}
	first, second := *script.insert("d"), *script.insert("d")
	gate.hold()
	firstDone := fx.startOp(first.op, first.id)
	fx.waitForLog(t, 0, 1)
	secondDone := fx.startOp(second.op, second.id)
	time.Sleep(150 * time.Millisecond)
	select {
	case got := <-secondDone:
		t.Fatalf("the second insert was answered (%+v, %v) while the first was not durable", got.answer, got.err)
	default:
	}
	if got := fx.wal.LastSequence(); got != 1 {
		t.Fatalf("the log holds %d records, want 1: the insert of an existing document takes no position", got)
	}
	gate.release()
	if got := fx.mustAnswer(t, firstDone); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("first insert = %+v, %v, want applied", got.answer, got.err)
	}
	if got := fx.mustAnswer(t, secondDone); got.err == nil || codeOf(t, got.err) != cluster.CodeDocumentExists {
		t.Fatalf("second insert = %+v, %v, want DOCUMENT_EXISTS", got.answer, got.err)
	}
	if got := fx.wal.LastSequence(); got != 1 {
		t.Fatalf("the log holds %d records, want 1", got)
	}
}

// TestARefusalIsNotDecidedOnAWriteWhoseFlushFailed: [GUARD: a refusal answered from the pending state]. The
// pending insert's flush fails, so whether the document exists is not known. The second insert must not be
// told DOCUMENT_EXISTS on the strength of it, and must not be applied: the pair is fenced until its replay.
func TestARefusalIsNotDecidedOnAWriteWhoseFlushFailed(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 6}
	first, second := *script.insert("d"), *script.insert("d")
	fail := make(chan struct{})
	var failOnce sync.Once
	letFail := func() { failOnce.Do(func() { close(fail) }) }
	t.Cleanup(letFail)
	errFlush := errors.New("the flush failed")
	override := func(uint64) (bool, error) {
		<-fail
		return true, errFlush
	}
	fx.wal.syncOverride.Store(&override)
	firstDone := fx.startOp(first.op, first.id)
	fx.waitForLog(t, 0, 1)
	secondDone := fx.startOp(second.op, second.id)
	time.Sleep(150 * time.Millisecond)
	letFail()
	requireUnknownOutcome(t, fx.mustAnswer(t, firstDone).err)
	got := fx.mustAnswer(t, secondDone)
	var coded *cluster.Error
	if errors.As(got.err, &coded) && coded.Code == cluster.CodeDocumentExists {
		t.Fatalf("the second insert was refused DOCUMENT_EXISTS on a write whose flush failed")
	}
	if got.err == nil && !got.answer.Held {
		t.Fatalf("the second insert = %+v, want held or an unknown outcome: the pair needs its replay", got.answer)
	}
	if fx.hasDocument(testSlot, "d") {
		t.Fatal("a document whose flush failed was applied")
	}
}

// gcFailFlushes makes every SyncThrough of fx wait until the returned fail is called, and then fail.
func gcFailFlushes(t *testing.T, fx *fixture) (fail func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	fail = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(fail)
	errFlush := errors.New("the flush failed")
	override := func(uint64) (bool, error) {
		<-gate
		return true, errFlush
	}
	fx.wal.syncOverride.Store(&override)
	return fail
}

// gcRecover is the pair's replay after a failed flush or apply: it makes the log durable, applies what the
// log holds and lifts the fence.
func gcRecover(t *testing.T, fx *fixture) {
	t.Helper()
	fx.wal.syncOverride.Store(nil)
	fx.wal.syncedFloor.Store(nil)
	if err := fx.wal.WAL.SyncThrough(fx.wal.LastSequence()); err != nil {
		t.Fatalf("syncing the log: %v", err)
	}
	fx.replayAll(fx.pairs)
	fx.markReady(testSlot)
}

// gcStartWindow starts every step with the flush held by whatever the caller armed and waits for each to
// reach the log before the next starts.
func gcStartWindow(t *testing.T, fx *fixture, steps []gcStep) []<-chan pairLockResult {
	t.Helper()
	base := fx.wal.LastSequence()
	var window []<-chan pairLockResult
	for i, step := range steps {
		window = append(window, fx.startOp(step.op, step.id))
		fx.waitForLog(t, base, uint64(i+1))
	}
	return window
}

// TestAFailedSharedFlushFailsEveryWriteBehindIt: [FAIL-FIRST on the base, which never has the three pending
// together]. Three writes of one document share a flush that fails: each is an unknown outcome, none is
// acknowledged, nothing of any of them is applied, and the pair is fenced. The replay then applies what the
// log holds, in order, and reaches the serial state.
func TestAFailedSharedFlushFailsEveryWriteBehindIt(t *testing.T) {
	script := &gcScript{t: t, group: 7}
	script.insert("d")
	script.push("d", gcQueue, "a")
	script.push("d", gcQueue, "b")
	_, wantStore := gcSerial(t, script.steps)

	fx := newGroupCommitFixture(t)
	before := gcDump(t, fx.kv)
	fail := gcFailFlushes(t, fx)
	window := gcStartWindow(t, fx, script.steps)
	fail()
	for i, done := range window {
		got := fx.mustAnswer(t, done)
		if got.err == nil {
			t.Fatalf("write %d was acknowledged (%+v) after its shared flush failed", i, got.answer)
		}
		requireUnknownOutcome(t, got.err)
	}
	gcRequireSameStore(t, "after the failed flush", gcDump(t, fx.kv), before)
	if pair := fx.pairs.Snapshot(testSlot, testDB); pair.Flags&flagReplayNeeded == 0 || !pair.AppliedPos.Zero() {
		t.Fatalf("pair = %+v, want replay-needed with nothing applied", pair)
	}
	gcRecover(t, fx)
	gcRequireSameStore(t, "after the pair's replay", gcDump(t, fx.kv), wantStore)
}

// TestADurablePrefixOfOneDocumentAppliesAndTheRestFails: [FAIL-FIRST on the base, as above]. The insert is
// durable; the flush of the two pushes behind it fails. The insert is applied and acknowledged, the pushes are
// unknown outcomes and are not applied, so the store is exactly the insert's. After the replay it is the
// serial state of all three.
func TestADurablePrefixOfOneDocumentAppliesAndTheRestFails(t *testing.T) {
	script := &gcScript{t: t, group: 8}
	script.insert("d")
	script.push("d", gcQueue, "a")
	script.push("d", gcQueue, "b")
	_, wantAll := gcSerial(t, script.steps)
	_, wantFirst := gcSerial(t, script.steps[:1])

	fx := newGroupCommitFixture(t)
	errFlush := errors.New("the flush failed")
	holdFirst, failRest := make(chan struct{}), make(chan struct{})
	var firstOnce, restOnce sync.Once
	releaseFirst := func() { firstOnce.Do(func() { close(holdFirst) }) }
	letFail := func() { restOnce.Do(func() { close(failRest) }) }
	t.Cleanup(releaseFirst)
	t.Cleanup(letFail)
	override := func(seq uint64) (bool, error) {
		if seq == 1 {
			if err := fx.wal.WAL.SyncThrough(seq); err != nil {
				return true, err
			}
			<-holdFirst // the first writer sleeps after its flush, before its second section
			return true, nil
		}
		<-failRest
		return true, errFlush
	}
	fx.wal.syncOverride.Store(&override)
	floor := uint64(1)
	fx.wal.syncedFloor.Store(&floor)

	window := gcStartWindow(t, fx, script.steps)
	letFail()
	for _, done := range window[1:] {
		requireUnknownOutcome(t, fx.mustAnswer(t, done).err)
	}
	gcRequireSameStore(t, "after the pushes' flush failed", gcDump(t, fx.kv), wantFirst)
	releaseFirst()
	if got := fx.mustAnswer(t, window[0]); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("the durable insert = %+v, %v, want applied", got.answer, got.err)
	}
	if pair := fx.pairs.Snapshot(testSlot, testDB); pair.AppliedPos.Seq != 1 || pair.Flags&flagReplayNeeded == 0 {
		t.Fatalf("pair = %+v, want applied through 1 and replay-needed", pair)
	}
	gcRecover(t, fx)
	gcRequireSameStore(t, "after the pair's replay", gcDump(t, fx.kv), wantAll)
}

// TestAnApplyFailureOfAPredecessorAppliesNothingBehindIt: [FAIL-FIRST on the base, as above]. The insert's
// Badger commit fails after the shared flush. The pushes that were decided on it are durable and answered
// with an apply failure, none is applied on a store that lacks the insert, and the replay applies all three in
// order.
func TestAnApplyFailureOfAPredecessorAppliesNothingBehindIt(t *testing.T) {
	script := &gcScript{t: t, group: 9}
	script.insert("d")
	script.push("d", gcQueue, "a")
	script.push("d", gcQueue, "b")
	_, wantStore := gcSerial(t, script.steps)

	fx := newGroupCommitFixture(t)
	before := gcDump(t, fx.kv)
	release := fx.pairLockHold(t)
	window := gcStartWindow(t, fx, script.steps)
	fx.kv.failing.Store(true)
	release()
	for i, done := range window {
		got := fx.mustAnswer(t, done)
		if got.err != nil || got.answer.ApplyFailure == nil {
			t.Fatalf("write %d = %+v, %v, want durable with an apply failure", i, got.answer, got.err)
		}
	}
	gcRequireSameStore(t, "after the insert's apply failed", gcDump(t, fx.kv), before)
	fx.kv.failing.Store(false)
	gcRecover(t, fx)
	gcRequireSameStore(t, "after the pair's replay", gcDump(t, fx.kv), wantStore)
}

// TestAnEpochMoveBehindAPendingWriteOfTheSameDocumentDrains: [GUARD: deciding on pending writes across an
// epoch]. The insert is pending at epoch e and the epoch moves before a push to the same document: the push
// waits for the insert to apply, then opens (e+1, 1) with PrevEnd the insert's position.
func TestAnEpochMoveBehindAPendingWriteOfTheSameDocumentDrains(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 10}
	insert, push := *script.insert("d"), *script.push("d", gcQueue, "a")
	release := fx.pairLockHold(t)
	first := fx.startOp(insert.op, insert.id)
	fx.waitForLog(t, 0, 1)
	fx.topo.setCommitted(testEpoch + 1)
	second := fx.startOp(push.op, push.id)
	time.Sleep(150 * time.Millisecond)
	if got := fx.wal.LastSequence(); got != 1 {
		t.Fatalf("the log holds %d records, want 1: a write that opens a new epoch waits for the pending ones to apply", got)
	}
	release()
	if got := fx.mustAnswer(t, first); got.err != nil {
		t.Fatalf("insert: %v", got.err)
	}
	if got := fx.mustAnswer(t, second); got.err != nil || got.answer.Pos != (cluster.Position{Epoch: testEpoch + 1, Seq: 1}) {
		t.Fatalf("push = %+v, %v, want the opener (e+1, 1)", got.answer, got.err)
	}
	if prev := fx.openerPrevEnd(t, 1); prev != (cluster.Position{Epoch: testEpoch, Seq: 1}) {
		t.Fatalf("the opener's PrevEnd = %s, want %d:1", prev, testEpoch)
	}
}

// TestAnEpochMoveAfterADecisionOnPendingWritesDecidesAgain: [GUARD: no epoch re-check after a decision on the
// pending state]. The epoch moves after the push was judged on the pending insert and before its append. The
// push must not be appended at epoch e behind the insert: it decides again, waits, and opens (e+1, 1).
func TestAnEpochMoveAfterADecisionOnPendingWritesDecidesAgain(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 11}
	insert, push := *script.insert("d"), *script.push("d", gcQueue, "a")
	release := fx.pairLockHold(t)
	first := fx.startOp(insert.op, insert.id)
	fx.waitForLog(t, 0, 1)
	fx.secondWriteSeesTheEpochMove(false)
	second := fx.startOp(push.op, push.id)
	time.Sleep(150 * time.Millisecond)
	release()
	if got := fx.mustAnswer(t, first); got.err != nil {
		t.Fatalf("insert: %v", got.err)
	}
	if got := fx.mustAnswer(t, second); got.err != nil || got.answer.Pos != (cluster.Position{Epoch: testEpoch + 1, Seq: 1}) {
		t.Fatalf("push = %+v, %v, want the opener (e+1, 1)", got.answer, got.err)
	}
	if prev := fx.openerPrevEnd(t, 1); prev != (cluster.Position{Epoch: testEpoch, Seq: 1}) {
		t.Fatalf("the opener's PrevEnd = %s, want %d:1", prev, testEpoch)
	}
}

// TestACatalogWriteDrainsAndIsDrainedBehind: [GUARD: a Rewrite write decided on pending writes, and a write
// decided on a pending Rewrite write]. A write that carries a Rewrite (the catalog's read-modify-write) reads
// the owner's committed store, so it waits for the pending write of its document and only then runs; and a
// write to the document of a pending Rewrite write waits for it in turn.
func TestACatalogWriteDrainsAndIsDrainedBehind(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 12}
	seed := *script.insert("d")
	if answer, err := fx.w.Write(context.Background(), seed.request()); err != nil || answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("seeding d: %+v, %v", answer, err)
	}
	var rewrites atomic.Int64
	rewriting := func(count int32) WriteRequest {
		step := *script.add("rewrite d", guardedUpdate(t, "d", nil))
		request := step.request()
		request.Rewrite = func() ([]cluster.FieldOp, error) {
			rewrites.Add(1)
			return []cluster.FieldOp{setField(gcCount, guardInt32(count))}, nil
		}
		return request
	}
	start := func(request WriteRequest) <-chan pairLockResult {
		done := make(chan pairLockResult, 1)
		go func() {
			answer, err := fx.w.Write(context.Background(), request)
			done <- pairLockResult{answer: answer, err: err}
		}()
		return done
	}
	mustApply := func(what string, done <-chan pairLockResult) {
		t.Helper()
		if got := fx.mustAnswer(t, done); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
			t.Fatalf("%s = %+v, %v, want applied", what, got.answer, got.err)
		}
	}

	// A Rewrite write behind a pending write of its document.
	gate := newGCGate(t, fx)
	gate.hold()
	base := fx.wal.LastSequence()
	plain := *script.setCount("d", 1)
	plainDone := start(plain.request())
	fx.waitForLog(t, base, 1)
	rewriteDone := start(rewriting(2))
	time.Sleep(150 * time.Millisecond)
	if got := fx.wal.LastSequence() - base; got != 1 {
		t.Fatalf("the log holds %d new records, want 1: a Rewrite write waits for the pending write of its document", got)
	}
	if got := rewrites.Load(); got != 0 {
		t.Fatalf("the Rewrite ran %d times while a write to its document was pending, want 0", got)
	}
	gate.release()
	mustApply("the plain write", plainDone)
	mustApply("the Rewrite write", rewriteDone)
	if got := scalarInt32(t, fx.storedScalar("d", gcCount)); got != 2 {
		t.Fatalf("Count = %d, want the Rewrite write's 2", got)
	}

	// A plain write behind a pending Rewrite write of its document.
	gate.hold()
	base = fx.wal.LastSequence()
	rewriteDone = start(rewriting(3))
	fx.waitForLog(t, base, 1)
	plain = *script.setCount("d", 4)
	plainDone = start(plain.request())
	time.Sleep(150 * time.Millisecond)
	if got := fx.wal.LastSequence() - base; got != 1 {
		t.Fatalf("the log holds %d new records, want 1: a write to the document of a pending Rewrite write waits for it", got)
	}
	gate.release()
	mustApply("the Rewrite write", rewriteDone)
	mustApply("the plain write", plainDone)
	if got := scalarInt32(t, fx.storedScalar("d", gcCount)); got != 4 {
		t.Fatalf("Count = %d, want the plain write's 4", got)
	}
}

// TestLargePendingWritesDrainInsteadOfBeingLaidOver: [GUARD: no bound on the pending state a first section
// builds under the pair lock]. Each upsert carries 600 KiB. The second is judged on the first (600 KiB laid)
// and joins its flush window; the third would lay 1.2 MiB, over maxPendingStateBytes, so it waits for the two
// to apply, as a same-document write did before the pending state existed. All three apply.
func TestLargePendingWritesDrainInsteadOfBeingLaidOver(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 15}
	var steps []gcStep
	for i := range 3 {
		steps = append(steps, *script.upsert("big", strings.Repeat(string(rune('a'+i)), 600<<10)))
		steps[i].name = fmt.Sprintf("upsert big %d", i)
	}
	gate := newGCGate(t, fx)
	gate.hold()
	window := gcStartWindow(t, fx, steps[:2])
	window = append(window, fx.startOp(steps[2].op, steps[2].id))
	time.Sleep(150 * time.Millisecond)
	if got := fx.wal.LastSequence(); got != 2 {
		t.Fatalf("the log holds %d records, want 2: the third write is behind more pending bytes than one first section lays over the store", got)
	}
	gate.release()
	for i, done := range window {
		if got := fx.mustAnswer(t, done); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
			t.Fatalf("%s = %+v, %v, want applied", steps[i].name, got.answer, got.err)
		}
	}
	if got, want := string(fx.storedScalar("big", 2)), string(guardString(strings.Repeat("c", 600<<10))); got != want {
		t.Fatalf("Name holds %d bytes starting %q, want the third upsert's", len(got), got[:min(len(got), 8)])
	}
}

// TestStagedWritesAreLaidInTheOrderTheFillMadeThem: [GUARD: the writes of a staged fill laid in another
// order]. A fill may write one key more than once (a cleanup deletes what the insert then sets), and the last
// write is what its batch commits. The staged batch keeps the writes in order with copies of their bytes, the
// view reads the last one, and a staged batch refuses to commit.
func TestStagedWritesAreLaidInTheOrderTheFillMadeThem(t *testing.T) {
	fx := newGroupCommitFixture(t)
	var batch stagedBatch
	key, value := []byte("k"), []byte("first")
	for _, step := range []func() error{
		func() error { return batch.Set(key, value) },
		func() error { return batch.Delete(key) },
		func() error { return batch.Set(key, []byte("last")) },
		func() error { return batch.Set([]byte("gone"), []byte("x")) },
		func() error { return batch.Delete([]byte("gone")) },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	// The caller may reuse its buffers once Set returned.
	copy(value, "XXXXX")
	if got := string(batch.writes[0].value); got != "first" {
		t.Fatalf("the staged batch holds %q for its first write, want its own copy of %q", got, "first")
	}
	if err := batch.Commit(false); err == nil {
		t.Fatal("a staged batch committed")
	}
	view := fx.kv.NewOverlay()
	defer view.Discard()
	if !layStaged(view, batch.writes) {
		t.Fatal("the view refused the staged writes")
	}
	if got, err := view.Get(key); err != nil || string(got) != "last" {
		t.Fatalf("the view reads k = %q, %v, want the last write %q", got, err, "last")
	}
	if got, err := view.Get([]byte("gone")); !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("the view reads gone = %q, %v, want not found: its last write is a delete", got, err)
	}
}

// gcSmallStore opens a Badger store whose transaction holds few entries (the bound follows the memtable), so
// a test can fill a view with keys without filling it with bytes.
func gcSmallStore(t *testing.T) *storage.BadgerKV {
	t.Helper()
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 8}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing Badger: %v", err)
		}
	})
	return kv
}

// TestMoreKeysThanAViewHoldsDrainInsteadOfBeingLaidOver: [GUARD: a view that refuses a staged write (Badger's
// ErrTxnTooBig) treated as anything but "wait for the pending writes"]. Each upsert writes 600 small fields of
// one document, on a store whose transaction holds fewer keys than a few such writes. The upserts join one
// flush window until the pending ones hold more keys than a view takes, well under maxPendingStateBytes; the
// next one cannot be judged on the pending state, so it waits for them to apply, as a same-document write did
// before. Every upsert is applied, and the answers, the store and a replay equal the serial reference's.
func TestMoreKeysThanAViewHoldsDrainInsteadOfBeingLaidOver(t *testing.T) {
	const wide, most = 600, 60
	script := &gcScript{t: t, group: 16}
	for i := range most {
		op := insertOp("w")
		op.Class, op.Fields = cluster.OpUpsert, nil
		for f := range wide {
			op.Fields = append(op.Fields, cluster.FieldOp{FieldID: gcWideFirst + uint16(f), Value: guardInt32(int32(i))})
		}
		script.add(fmt.Sprintf("wide upsert %d", i), op)
	}

	fx := newGroupCommitFixtureOn(t, gcSmallStore(t), wide)
	var drains atomic.Int64
	fx.w.cfg.DrainObserved = func(time.Duration) { drains.Add(1) }
	gate := newGCGate(t, fx)
	gate.hold()
	var window []<-chan pairLockResult
	waited := -1
	for i, step := range script.steps {
		window = append(window, fx.startOp(step.op, step.id))
		deadline := time.Now().Add(3 * time.Second)
		for fx.wal.LastSequence() < uint64(i+1) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if fx.wal.LastSequence() < uint64(i+1) {
			waited = i
			break
		}
	}
	if waited < 2 {
		gate.release()
		t.Fatalf("upsert %d was the first not to join the flush window, want at least two to join and a later one to wait (-1: all %d joined)", waited, most)
	}

	// What stopped it is the view, not the byte bound: the pending writes that were staged hold fewer bytes
	// than the bound, and a fresh view refuses them.
	var staged []stagedWrite
	stagedBytes := 0
	fx.pairs.WithPipeline(testSlot, testDB, func(_ *cluster.Pair, pending *cluster.Pipeline) bool {
		for i := range pending.Len() {
			if work := pending.At(i).Work.(*pendingApply); work.isStaged {
				staged = append(staged, work.staged...)
				stagedBytes += work.stagedBytes
			}
		}
		return true
	})
	view := fx.kv.NewOverlay()
	refused := !layStaged(view, staged)
	view.Discard()
	t.Logf("%d upserts joined; the staged pending writes hold %d keys in %d bytes", waited, len(staged), stagedBytes)
	if stagedBytes > maxPendingStateBytes || !refused {
		gate.release()
		t.Fatalf("the pending writes hold %d keys in %d bytes (bound %d) and a view refused them: %t; want under the byte bound and refused by the view", len(staged), stagedBytes, maxPendingStateBytes, refused)
	}

	gate.release()
	sent := script.steps[:waited+1]
	got := make([]gcResult, len(sent))
	for i, done := range window {
		answered := fx.mustAnswer(t, done)
		got[i] = gcResultOf(answered.answer, answered.err)
	}
	if observed := drains.Load(); observed != 1 {
		t.Fatalf("%d waits for the pending list were observed, want 1: the upsert the view could not be built for", observed)
	}
	reference := newGroupCommitFixtureOn(t, gcSmallStore(t), wide)
	want := make([]gcResult, len(sent))
	for i, step := range sent {
		want[i] = gcResultOf(reference.w.Write(context.Background(), step.request()))
		if !want[i].admitted {
			t.Fatalf("the serial reference did not admit %s: %s", step.name, want[i].summary)
		}
	}
	gcRequireSameAnswers(t, sent, got, want)
	gcRequireSameStore(t, "after the upserts", gcDump(t, fx.kv), gcDump(t, reference.kv))
	replayed := newGroupCommitFixtureOn(t, gcSmallStore(t), wide)
	replayer := cluster.NewReplayer(fx.wal.WAL, func(slot uint16, db uint64) cluster.Position {
		return replayed.pairs.Snapshot(slot, db).AppliedPos
	})
	if err := replayer.Replay(0, cluster.Position{}, replayed.w.Replay); err != nil {
		t.Fatalf("replaying the log into a fresh store: %v", err)
	}
	gcRequireSameStore(t, "after a replay of the log", gcDump(t, replayed.kv), gcDump(t, reference.kv))
}

// TestARetryOfAPendingUpsertWaitsAndIsDeduped: [GUARD: no dedupe key in the overlap rule]. An upsert is
// pending and its retry arrives under the same request id. Judged on the pending state the retry would be
// admitted, because an upsert over a live document is always admitted, and it would be appended and applied a
// second time: the dedupe entry of a pending write is not in the pending state. The dedupe key makes it wait;
// it is then answered from the original's entry, at the original's position, and the log holds one record.
// (The retry of a pending insert does not need the key: it is refused on the pending state and decided again.)
func TestARetryOfAPendingUpsertWaitsAndIsDeduped(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 17}
	upsert := *script.upsert("d", "once")
	gate := newGCGate(t, fx)
	gate.hold()
	original := fx.startOp(upsert.op, upsert.id)
	fx.waitForLog(t, 0, 1)
	retry := fx.startOp(upsert.op, upsert.id)
	time.Sleep(150 * time.Millisecond)
	if got := fx.wal.LastSequence(); got != 1 {
		gate.release()
		t.Fatalf("the log holds %d records while the original is pending, want 1: its retry was appended as a new write", got)
	}
	gate.release()
	first, second := fx.mustAnswer(t, original), fx.mustAnswer(t, retry)
	if first.err != nil || first.answer.Outcome != machine.OutcomeApplied || first.answer.Deduped {
		t.Fatalf("original = %+v, %v, want applied", first.answer, first.err)
	}
	if second.err != nil || !second.answer.Deduped || second.answer.Pos != first.answer.Pos {
		t.Fatalf("retry = %+v, %v, want deduped at the original's position %s", second.answer, second.err, first.answer.Pos)
	}
	if got := len(fx.logged()); got != 1 {
		t.Fatalf("the log holds %d records, want 1", got)
	}
	if pair := fx.pairs.Snapshot(testSlot, testDB); pair.Ordinal != 1 {
		t.Fatalf("the pair's ordinal is %d, want 1: the upsert was applied once", pair.Ordinal)
	}
}

// gcSink records what a claim's sink was handed.
type gcSink struct {
	mu       sync.Mutex
	calls    int
	elements []string
}

func (s *gcSink) take(elements [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	for _, element := range elements {
		s.elements = append(s.elements, string(element))
	}
}

func (s *gcSink) seen() (int, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, append([]string(nil), s.elements...)
}

// TestAClaimBehindAPendingPushLeasesItOnce: [FAIL-FIRST on the base]. A push is pending; a claim of the same
// queue joins its flush window and leases the pushed message, and a second claim joins behind both. Deciding
// the second claim fills the first on the pending state, which must not hand anything to the first claim's
// caller: each sink is called once, by the apply, after the flush.
func TestAClaimBehindAPendingPushLeasesItOnce(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 13}
	seed := *script.insert("d")
	if answer, err := fx.w.Write(context.Background(), seed.request()); err != nil || answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("seeding d: %+v, %v", answer, err)
	}
	var firstSink, secondSink gcSink
	steps := []gcStep{*script.push("d", gcQueue, "m1"), *script.claim("d", firstSink.take), *script.claim("d", secondSink.take)}
	gate := newGCGate(t, fx)
	gate.hold()
	base := fx.wal.LastSequence()
	var window []<-chan pairLockResult
	for i, step := range steps {
		done := make(chan pairLockResult, 1)
		go func() {
			answer, err := fx.w.Write(context.Background(), step.request())
			done <- pairLockResult{answer: answer, err: err}
		}()
		window = append(window, done)
		fx.waitForLog(t, base, uint64(i+1))
	}
	if calls, _ := firstSink.seen(); calls != 0 {
		t.Fatalf("the first claim's sink was called %d times before its flush", calls)
	}
	gate.release()
	for i, done := range window {
		if got := fx.mustAnswer(t, done); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
			t.Fatalf("step %d (%s) = %+v, %v, want applied", i, steps[i].name, got.answer, got.err)
		}
	}
	calls, leased := firstSink.seen()
	if calls != 1 || len(leased) != 1 || leased[0] != string(gcElement(t, "m1")) {
		t.Fatalf("the first claim's sink was called %d times with %d messages, want once with the pushed message", calls, len(leased))
	}
	if _, leased := secondSink.seen(); len(leased) != 0 {
		t.Fatalf("the second claim leased %d messages, want none: the first holds the only one", len(leased))
	}
}

// gcQueueOf lists what a queue of the fixture holds, oldest first.
func gcQueueOf(t *testing.T, fx *fixture, id string, field uint16, engine store.FieldEngine) []string {
	t.Helper()
	owner := storage.Key(testSlot, testDB, testBucket, storage.NSFieldStore, u30iEncode(id))
	ref := store.FieldRef{Owner: owner, FieldID: field, Engine: engine}
	snapshot := fx.kv.NewSnapshot()
	defer snapshot.Discard()
	var held []string
	if err := store.FieldPeekLive(snapshot, ref, 1<<20, nil, func(entry store.FieldEntry) error {
		held = append(held, string(entry.Value))
		return nil
	}); err != nil {
		t.Fatalf("reading %s.%d: %v", id, field, err)
	}
	return held
}

// TestConcurrentWritersOnHotDocumentsKeepEveryWrite: [GUARD, run under -race]. Twelve clients push to the
// queue of one document and the stack of another, two pop the queue, and four insert other documents, all on
// one pair with a short flush. Every acknowledged push is in the store or was popped, exactly once; the pushes
// of one client stay in the order it sent them; and the store equals what a replay of the log reaches.
func TestConcurrentWritersOnHotDocumentsKeepEveryWrite(t *testing.T) {
	fx := newGroupCommitFixture(t)
	seeds := &gcScript{t: t, group: 14}
	for _, step := range []gcStep{*seeds.insert("q"), *seeds.insert("s")} {
		if answer, err := fx.w.Write(context.Background(), step.request()); err != nil || answer.Outcome != machine.OutcomeApplied {
			t.Fatalf("%s: %+v, %v", step.name, answer, err)
		}
	}
	var flushes atomic.Int64
	fx.wal.SetFsyncHook(func() {
		flushes.Add(1)
		time.Sleep(time.Millisecond)
	})
	const queueClients, stackClients, poppers, inserters, perClient = 8, 4, 2, 4, 25
	var wait sync.WaitGroup
	var poppedMu sync.Mutex
	var popped []string
	client := func(group byte, body func(script *gcScript, n int) *gcStep, onAnswer func(n int, answer WriteAnswer)) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			script := &gcScript{t: t, group: group}
			for n := range perClient {
				step := *body(script, n)
				answer, err := fx.w.Write(context.Background(), step.request())
				if err != nil || answer.Outcome != machine.OutcomeApplied {
					t.Errorf("%s = %+v, %v, want applied", step.name, answer, err)
					return
				}
				if onAnswer != nil {
					onAnswer(n, answer)
				}
			}
		}()
	}
	for c := range queueClients {
		client(byte(0x20+c), func(script *gcScript, n int) *gcStep { return script.push("q", gcQueue, fmt.Sprintf("q%d-%02d", c, n)) }, nil)
	}
	for c := range stackClients {
		client(byte(0x40+c), func(script *gcScript, n int) *gcStep { return script.push("s", gcStack, fmt.Sprintf("s%d-%02d", c, n)) }, nil)
	}
	for c := range poppers {
		client(byte(0x60+c), func(script *gcScript, _ int) *gcStep { return script.pop("q", gcQueue) }, func(_ int, answer WriteAnswer) {
			if len(answer.Result) == 0 {
				return
			}
			poppedMu.Lock()
			popped = append(popped, string(answer.Result))
			poppedMu.Unlock()
		})
	}
	for c := range inserters {
		client(byte(0x80+c), func(script *gcScript, n int) *gcStep { return script.insert(fmt.Sprintf("other%d-%02d", c, n)) }, nil)
	}
	wait.Wait()
	fx.wal.SetFsyncHook(nil)
	if t.Failed() {
		return
	}

	queue := gcQueueOf(t, fx, "q", gcQueue, store.FieldFIFO)
	seen := map[string]int{}
	for _, element := range append(append([]string(nil), queue...), popped...) {
		seen[element]++
	}
	type sent struct{ client, n int }
	sentAs := map[string]sent{}
	lastOf := map[int]int{}
	for c := range queueClients {
		lastOf[c] = -1
		for n := range perClient {
			element := string(gcElement(t, fmt.Sprintf("q%d-%02d", c, n)))
			sentAs[element] = sent{client: c, n: n}
			if got := seen[element]; got != 1 {
				t.Fatalf("push q%d-%02d is in the queue or popped %d times, want once", c, n, got)
			}
		}
	}
	if len(seen) != queueClients*perClient {
		t.Fatalf("the queue and the pops hold %d distinct messages, want %d", len(seen), queueClients*perClient)
	}
	for _, element := range queue {
		push := sentAs[element]
		if push.n <= lastOf[push.client] {
			t.Fatalf("client %d's push %d is in the queue behind its push %d: one client's pushes keep their order", push.client, push.n, lastOf[push.client])
		}
		lastOf[push.client] = push.n
	}
	if got := len(gcQueueOf(t, fx, "s", gcStack, store.FieldLIFO)); got != stackClients*perClient {
		t.Fatalf("the stack holds %d messages, want %d", got, stackClients*perClient)
	}
	gcRequireSameStore(t, "the live store against a replay of its log", gcDump(t, fx.kv), gcReplayed(t, fx))
	writes := int64((queueClients + stackClients + poppers + inserters) * perClient)
	t.Logf("%d writes took %d flush rounds", writes, flushes.Load())
}

// TestSameDocumentPushesThroughTheNodeShareFlushes: [FAIL-FIRST on the base, where one document takes one
// push per flush round]. Sixteen clients push to the aggregated queue of one document through the node's own
// API with a slow flush: the 96 pushes take fewer than half as many flush rounds, and the queue's sum, sum by
// and count by equal what the pushes add up to, so no push was judged or applied on a state missing another.
func TestSameDocumentPushesThroughTheNodeShareFlushes(t *testing.T) {
	node := aggRig(t)
	ctx := context.Background()
	var flushes atomic.Int64
	node.wal.SetFsyncHook(func() {
		flushes.Add(1)
		time.Sleep(5 * time.Millisecond)
	})
	const clients, pushesPerClient = 16, 6
	currencies := []string{"USD", "EUR", "GBP"}
	want := aggExpected{bySum: map[string]int64{}, byCount: map[string]uint64{}}
	var mu sync.Mutex
	var wait sync.WaitGroup
	for client := range clients {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for n := range pushesPerClient {
				amount := int64(client*100 + n + 1)
				currency := currencies[(client+n)%len(currencies)]
				if err := node.Push(ctx, PushRequest{StoreTarget: aggTarget("Fifo"), Element: expense(amount, currency)}); err != nil {
					t.Errorf("push: %v", err)
					return
				}
				mu.Lock()
				want.sum += amount
				want.bySum[currency] += amount
				want.byCount[currency]++
				mu.Unlock()
			}
		}()
	}
	wait.Wait()
	node.wal.SetFsyncHook(nil)
	if t.Failed() {
		return
	}
	checkAggregatesOf(t, node, "l1", "Fifo", want)
	const pushes = clients * pushesPerClient
	rounds := flushes.Load()
	t.Logf("%d pushes to one document took %d flush rounds", pushes, rounds)
	if rounds < 1 || rounds > pushes/2 {
		t.Fatalf("%d pushes to one document took %d flush rounds, want 1 to %d: more means they did not share group commits, none that the flush hook is not counting", pushes, rounds, pushes/2)
	}
}

// gcRandomScript is n random writes over three documents, one of which does not exist at the start, covering
// every class the fixture takes but the lease classes (a claim's nonce is random, so two writers never agree
// on its bytes): inserts, upserts, deletes, plain and guarded updates (a guard may meet a field an earlier unset removed), pushes, pops, puts, incs and takes on
// every store type, and retries of earlier requests.
func gcRandomScript(t *testing.T, seed int64, n int) *gcScript {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	script := &gcScript{t: t, group: byte(seed)}
	docs := []string{"a", "b", "c"}
	keys := []string{"k1", "k2", "k3"}
	entries := []string{"e1", "e2", "e3"}
	script.insert("a")
	script.insert("b")
	for len(script.steps) < n {
		doc := docs[rng.Intn(len(docs))]
		label := fmt.Sprintf("v%d", len(script.steps))
		switch roll := rng.Intn(100); {
		case roll < 5:
			script.insert(doc)
		case roll < 11:
			script.upsert(doc, label)
		case roll < 14:
			script.delete(doc)
		case roll < 18:
			script.setCount(doc, int32(rng.Intn(4)))
		case roll < 21:
			script.unsetCount(doc)
		case roll < 24:
			// A compare-and-set on a value an unset just removed: serially it is not applied, and on a pending
			// state that dropped the unset's staged delete it would be.
			value := int32(rng.Intn(4))
			script.setCount(doc, value)
			script.unsetCount(doc)
			script.casCount(doc, value, (value+1)%4)
		case roll < 30:
			from := int32(rng.Intn(4))
			script.casCount(doc, from, (from+1)%4)
		case roll < 39:
			script.push(doc, gcQueue, label)
		case roll < 43:
			script.inc(doc, []uint16{gcTable, gcTree}[rng.Intn(2)], keys[rng.Intn(len(keys))], int32(1+rng.Intn(3)))
		case roll < 51:
			script.pop(doc, gcQueue)
		case roll < 55:
			script.popN(doc, gcQueue, 1+rng.Intn(3))
		case roll < 62:
			script.push(doc, gcStack, label)
		case roll < 67:
			script.pop(doc, gcStack)
		case roll < 74:
			script.heapPush(doc, int64(rng.Intn(5)), entries[rng.Intn(len(entries))], label)
		case roll < 78:
			script.pop(doc, gcRanked)
		case roll < 81:
			script.heapTake(doc, entries[rng.Intn(len(entries))])
		case roll < 86:
			script.put(doc, gcTable, keys[rng.Intn(len(keys))], label)
		case roll < 90:
			script.put(doc, gcTree, keys[rng.Intn(len(keys))], label)
		case roll < 93:
			script.take(doc, gcTable, keys[rng.Intn(len(keys))])
		case roll < 96:
			script.take(doc, gcTree, keys[rng.Intn(len(keys))])
		default:
			script.retry(rng.Intn(len(script.steps)))
		}
	}
	return script
}

// TestRandomWriteSequencesMatchASerialReference: [FAIL-FIRST on the base, which admits no write behind a
// pending write of its document]. For each seed, a random sequence of writes over three documents is sent in
// random flush windows. Every write the serial reference admits must join the window it arrives in; every
// answer (position, result, refusal code, dedupe, guard verdict), the store, and the store a replay of the log
// reaches must equal the serial reference's.
func TestRandomWriteSequencesMatchASerialReference(t *testing.T) {
	seeds, steps := 8, 160
	if testing.Short() {
		seeds = 2
	}
	for seed := 1; seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			script := gcRandomScript(t, int64(seed), steps)
			reference, wantStore := gcSerial(t, script.steps)
			admitted := 0
			for _, result := range reference {
				if result.admitted {
					admitted++
				}
			}
			if admitted < steps/3 {
				t.Fatalf("the serial reference admitted %d of %d writes: the script exercises too little", admitted, steps)
			}
			fx := newGroupCommitFixture(t)
			gate := newGCGate(t, fx)
			rng := rand.New(rand.NewSource(int64(seed) * 7919))
			size := 0
			got := gcRun(t, fx, gate, script.steps, reference, func(int) bool {
				size++
				if size >= 40 || rng.Intn(12) == 0 {
					size = 0
					return true
				}
				return false
			})
			gcRequireSameAnswers(t, script.steps, got, reference)
			gcRequireSameStore(t, "after the script", gcDump(t, fx.kv), wantStore)
			gcRequireSameStore(t, "after a replay of the script's log", gcReplayed(t, fx), wantStore)
			t.Logf("%d writes, %d admitted, %d flush rounds", len(script.steps), admitted, gate.rounds.Load())
		})
	}
}

// TestAGuardBehindAPendingUnsetDoesNotHold: a write decided on the pending state of its document sees the
// deletes of the writes ahead of it. An unset of Name is pending, so the guard "if Name is Ada" of the next
// write must fail with NOT_APPLIED, as it does serially; a view that dropped the staged delete would admit it.
func TestAGuardBehindAPendingUnsetDoesNotHold(t *testing.T) {
	fx := newGuardFixture(t)
	fx.requirePipelined(t)
	fx.mustWrite(testSlot, "s1") // Name = "Ada"
	base := fx.wal.LastSequence()
	release := fx.pairLockHold(t)
	first := fx.startOp(guardedUpdate(t, "s1", nil, cluster.FieldOp{FieldID: 2, OpCode: cluster.UpdateUnset}), pipelineRequestID(7, 1))
	fx.waitForLog(t, base, 1)
	second := fx.startOp(guardedUpdate(t, "s1", []cluster.GuardTerm{{FieldID: 2, Value: guardString("Ada")}}, setField(2, guardString("Bob"))), pipelineRequestID(7, 2))
	time.Sleep(150 * time.Millisecond)
	release()
	if got := fx.mustAnswer(t, first); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("unset = %+v, %v", got.answer, got.err)
	}
	if got := fx.mustAnswer(t, second); got.err != nil || !got.answer.NotApplied {
		t.Fatalf("guard behind a pending unset = %+v, %v, want NOT_APPLIED; Name now %q", got.answer, got.err, fx.storedScalar("s1", 2))
	}
}
