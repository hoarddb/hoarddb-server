package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/internal/storeimage"
	"github.com/hoarddb/hoarddb-server/storage"

	badger "github.com/dgraph-io/badger/v4"
)

// BUG-0827's two last closure boxes, at node level: T4, the property test over random legal crash
// images, and the fault-injection proof, a crash image taken at each named fault point of a store
// sync and of a flush. Both apply a workload of acknowledged non-idempotent verbs (increment,
// push, pop) to a few documents; the expected state after the restart is exactly those operations
// applied once, in order (the node's own log carries every acknowledgement, so the store's
// answer to the restart is the whole of what is checked).
//
// The images are built from the store's own captures (internal/storeimage), as T1 and T10 do, and
// follow T10's legality rules: a memtable log is at least what the last completed sync made
// durable, the marker is a completed sync's, every other file is the kill instant's. No value
// goes to the value log (every document here is far below Badger's 1 MiB threshold), so the
// value-log rules of T3 play no part.

var (
	nodePropertySeed   = flag.Uint64("node-property-seed", 0, "T4 (TestNodeReopensWithEveryAckedWriteOnce): the first round's seed, 0 for one from the clock; round r runs seed+r")
	nodePropertyRounds = flag.Int("node-property-rounds", 12, "T4: the number of rounds")
)

const nodePropertyPage = 4096

var nodePropertyDocs = []string{"d0", "d1", "d2"}

// ackedWorkload applies verbs to a node and keeps the model of what the node acknowledged.
type ackedWorkload struct {
	t         *testing.T
	node      *Node
	rng       *rand.Rand
	nextID    uint64
	nextItem  int
	count     map[string]int64
	queue     map[string][]string
	acked     int
	fillIndex int
	dbID      uint64
	boxID     uint64
}

func newAckedWorkload(t *testing.T, node *Node, rng *rand.Rand) *ackedWorkload {
	t.Helper()
	ctx := context.Background()
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	boxID, err := node.CreateBucket(ctx, u30iDB, "Box", Field{Name: "Name", Type: "string"}, Field{Name: "Count", Type: "int"},
		Field{Name: "Queue", Type: "fifoStore"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "Fill", Field{Name: "Data", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	workload := &ackedWorkload{t: t, node: node, rng: rng, count: map[string]int64{}, queue: map[string][]string{}, dbID: dbID, boxID: boxID}
	for _, docID := range nodePropertyDocs {
		if _, err := node.Insert(ctx, u30iDB, "Box", bson.D{{Key: "_id_", Value: docID}, {Key: "Name", Value: docID}}); err != nil {
			t.Fatal(err)
		}
	}
	return workload
}

func (w *ackedWorkload) requestID() WriteOption {
	w.nextID++
	var id [16]byte
	id[0], id[1] = 0x0c, 0x27
	binary.BigEndian.PutUint64(id[8:], w.nextID)
	return WithRequestID(id)
}

func (w *ackedWorkload) target(docID string) StoreTarget {
	return StoreTarget{Database: u30iDB, Bucket: "Box", ID: docID, Field: "Queue"}
}

func (w *ackedWorkload) increment(docID string) {
	w.t.Helper()
	req := UpdateRequest{Database: u30iDB, Bucket: "Box", ID: docID, Inc: bson.D{{Key: "Count", Value: int64(1)}}}
	if _, err := w.node.Update(context.Background(), req, w.requestID()); err != nil {
		w.t.Fatalf("increment of %s: %v", docID, err)
	}
	w.count[docID]++
	w.acked++
}

func (w *ackedWorkload) push(docID string) {
	w.t.Helper()
	w.nextItem++
	item := fmt.Sprintf("item-%04d", w.nextItem)
	req := PushRequest{StoreTarget: w.target(docID), Element: bson.D{{Key: "item", Value: item}}}
	if err := w.node.Push(context.Background(), req, w.requestID()); err != nil {
		w.t.Fatalf("push of %s to %s: %v", item, docID, err)
	}
	w.queue[docID] = append(w.queue[docID], item)
	w.acked++
}

func (w *ackedWorkload) pop(docID string) {
	w.t.Helper()
	popped, err := w.node.Pop(context.Background(), PopRequest{StoreTarget: w.target(docID)}, w.requestID())
	if err != nil {
		w.t.Fatalf("pop from %s: %v", docID, err)
	}
	if len(w.queue[docID]) == 0 {
		if popped.Found {
			w.t.Fatalf("pop from the empty queue of %s found an element", docID)
		}
		return
	}
	got := bson.Raw(popped.Element).Lookup("item").StringValue()
	if !popped.Found || got != w.queue[docID][0] {
		w.t.Fatalf("pop from %s returned %q (found %v), the model's head is %q", docID, got, popped.Found, w.queue[docID][0])
	}
	w.queue[docID] = w.queue[docID][1:]
	w.acked++
}

// operations applies n random verbs on random documents; increments and pushes outweigh pops.
func (w *ackedWorkload) operations(n int) {
	w.t.Helper()
	for range n {
		docID := nodePropertyDocs[w.rng.IntN(len(nodePropertyDocs))]
		switch verb := w.rng.IntN(10); {
		case verb < 4:
			w.increment(docID)
		case verb < 8:
			w.push(docID)
		default:
			w.pop(docID)
		}
	}
}

// fillUntilRotation inserts documents until the memtable holds a new log, so that the writes
// before it sit in a rotated-out log and the writes after it in the next one.
func (w *ackedWorkload) fillUntilRotation(dir string) {
	w.t.Helper()
	before := memLogs(w.t, dir)
	filler := strings.Repeat("f", 256<<10)
	for {
		if w.fillIndex > 4000 {
			w.t.Fatalf("SCENARIO NOT REACHED: no memtable rotation after %d filler documents", w.fillIndex)
		}
		w.fillIndex++
		doc := bson.D{{Key: "_id_", Value: fmt.Sprintf("fill-%05d", w.fillIndex)}, {Key: "Data", Value: filler}}
		if _, err := w.node.Insert(context.Background(), u30iDB, "Fill", doc); err != nil {
			w.t.Fatal(err)
		}
		if after := memLogs(w.t, dir); !slices.Equal(before, after) {
			return
		}
	}
}

// warmFirstFlush rotates the memtable and waits until a table is flushed. A store killed in the
// middle of its very first flush has a MANIFEST that names no table beside a table file, which the
// node refuses to open (T10 builds that image on purpose and expects the refusal); this test is
// about the images a store reopens from, so it starts after the first flush.
func (w *ackedWorkload) warmFirstFlush(dir string) {
	w.t.Helper()
	w.fillUntilRotation(dir)
	deadline := time.Now().Add(vouchedTestTimeout)
	for tableFiles(takeStore(w.t, dir)) == 0 {
		if time.Now().After(deadline) {
			w.t.Fatal("SCENARIO NOT REACHED: no table was flushed after the first rotation")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// requireState fails t unless node holds exactly the model: every counter, every queue in order.
func (w *ackedWorkload) requireState(t *testing.T, node *Node, label string) {
	t.Helper()
	ctx := t.Context()
	for _, docID := range nodePropertyDocs {
		doc, err := node.Get(ctx, u30iDB, "Box", docID)
		if err != nil {
			t.Errorf("%s: reading %s: %v", label, docID, err)
			continue
		}
		var gotCount int64
		if value, err := bson.Raw(doc.Body).LookupErr("Count"); err == nil {
			gotCount, _ = value.AsInt64OK()
		}
		if gotCount != w.count[docID] {
			t.Errorf("%s: %s counter is %d, the node acknowledged %d increments", label, docID, gotCount, w.count[docID])
		}
		elements, err := node.Peek(ctx, PeekRequest{StoreTarget: w.target(docID), Count: 100})
		if err != nil {
			t.Errorf("%s: peeking the queue of %s: %v", label, docID, err)
			continue
		}
		gotQueue := make([]string, 0, len(elements))
		for _, element := range elements {
			gotQueue = append(gotQueue, bson.Raw(element).Lookup("item").StringValue())
		}
		if !slices.Equal(gotQueue, w.queue[docID]) {
			t.Errorf("%s: %s queue is %v, the acknowledged pushes and pops leave %v", label, docID, gotQueue, w.queue[docID])
		}
	}
}

// crashImageTaken is what a kill leaves: lastSync is the store right after the last completed
// store sync, now the store at the kill instant, marker a completed sync's capture.
type crashImageTaken struct {
	lastSync, now, marker storeimage.Capture
}

// trimmedLog is a memtable log's written bytes: Badger preallocates the log, so the tail is zeros.
func trimmedLog(content []byte) []byte { return bytes.TrimRight(content, "\x00") }

// build is the image's store. Every memtable log of the kill instant is cut at a page boundary
// at or above what the last sync made durable; a log created after that sync may be missing. With
// worst set, a log the last sync knew is cut at exactly what that sync made durable and a newer
// one is whole: the image where a later commit survives without an earlier one, which is the hole
// BUG-0827 is about.
func (c crashImageTaken) build(t *testing.T, rng *rand.Rand, worst bool) storeimage.Capture {
	t.Helper()
	image := storeimage.Capture{}
	for name, content := range c.now {
		switch {
		case name == "VOUCHED":
			if marker, ok := c.marker[name]; ok {
				image[name] = marker
			}
		case strings.HasSuffix(name, ".mem"):
			synced, existed := c.lastSync[name]
			durable, later := len(trimmedLog(synced)), trimmedLog(content)
			if durable > len(later) {
				t.Fatalf("the log %s shrank from %d to %d bytes between two captures of one life", name, durable, len(later))
			}
			if !existed && !worst && rng.IntN(3) == 0 {
				continue // created after the last sync: its directory entry may not be durable
			}
			cutAt := len(later)
			switch {
			case existed && worst:
				cutAt = durable
			case !worst && rng.IntN(2) == 0:
				cutAt = durable
			case !worst:
				low, high := durable/nodePropertyPage, (len(later)+nodePropertyPage-1)/nodePropertyPage
				cutAt = max(min((low+rng.IntN(high-low+1))*nodePropertyPage, len(later)), durable)
			}
			cut := make([]byte, len(content))
			copy(cut, later[:cutAt])
			image[name] = cut
		default:
			image[name] = content
		}
	}
	return image
}

// restartOn writes image as the store of a copy of the stopped node in dir and opens a node on it.
func restartOn(t *testing.T, dir string, store storeimage.Capture) *Node {
	t.Helper()
	imageDir := t.TempDir()
	writeStoreImage(t, imageDir, store)
	copyNodeExceptStore(t, dir, imageDir)
	return openNodeWithMemtable(t, imageDir, 8)
}

// nodePropertyReach counts what the rounds reached, so that a green run can be told from a run
// that never built the case.
type nodePropertyReach struct {
	rounds, laterLog, holed int
}

// TestNodeReopensWithEveryAckedWriteOnce is T4 (BUG-0827 acceptance, the property test): rounds of
// a mixed workload of increments, pushes and pops on three documents, store syncs and memtable
// rotations at random points; at the end the image of a kill, composed from legal choices (see
// crashImageTaken.build), is reopened by a node, and every document must hold exactly the
// acknowledged operations applied once, in order. A round whose seed fails reruns with
// -node-property-seed=<seed> -node-property-rounds=1; the operations repeat, the flusher's timing
// may not.
func TestNodeReopensWithEveryAckedWriteOnce(t *testing.T) {
	base := *nodePropertySeed
	if base == 0 {
		base = uint64(time.Now().UnixNano())
	}
	t.Logf("T4: seed %d, %d rounds (rerun with -node-property-seed=%d -node-property-rounds=%d)", base, *nodePropertyRounds, base, *nodePropertyRounds)
	var reach nodePropertyReach
	for round := range *nodePropertyRounds {
		seed := base + uint64(round)
		if !t.Run(fmt.Sprintf("round %d seed %d", round, seed), func(t *testing.T) { runNodePropertyRound(t, seed, &reach) }) {
			t.Fatalf("round %d failed; rerun it alone with -node-property-seed=%d -node-property-rounds=1", round, seed)
		}
	}
	t.Logf("T4 reach: %d rounds, %d with a memtable log created after the last sync, %d whose image opened alone, without the cut, held fewer keys than the node had", reach.rounds, reach.laterLog, reach.holed)
	if *nodePropertyRounds >= 10 {
		if reach.laterLog == 0 {
			t.Error("SCENARIO NOT REACHED: no round's image holds a memtable log created after the last sync")
		}
		if reach.holed == 0 {
			t.Error("SCENARIO NOT REACHED: no round's image has the hole (a later write kept without an earlier one)")
		}
	}
}

func runNodePropertyRound(t *testing.T, seed uint64, reach *nodePropertyReach) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	dir := t.TempDir()
	node := openNodeWithMemtable(t, dir, 8)
	workload := newAckedWorkload(t, node, rng)

	workload.warmFirstFlush(dir)
	var syncs []storeimage.Capture
	syncNow := func() {
		t.Helper()
		if err := node.kv.Sync(); err != nil {
			t.Fatal(err)
		}
		syncs = append(syncs, takeStore(t, dir))
	}
	syncNow()
	// With the flusher held, a rotated-out log is the only copy of its writes until the kill: the
	// image where a later log is kept without an earlier one. Without the hold the flusher is
	// usually faster than the kill instant and the image holds the table instead. A held flusher
	// lets one rotation queue, so the rounds that hold rotate once, in the tail.
	held := rng.IntN(2) == 0
	letGo := func() {}
	if held {
		letGo = holdFlusher(t, dir)
	}
	for phase := 0; phase < 2+rng.IntN(3); phase++ {
		workload.operations(2 + rng.IntN(8))
		switch rng.IntN(4) {
		case 0:
			syncNow()
		case 1:
			if !held {
				workload.fillUntilRotation(dir)
			}
		}
	}
	// The tail always has a rotation after the last sync, then writes in the new log: the shape of
	// the hole.
	workload.operations(2 + rng.IntN(4))
	workload.fillUntilRotation(dir)
	workload.operations(2 + rng.IntN(4))

	lastSync := syncs[len(syncs)-1]
	now := takeStore(t, dir)
	kill := crashImageTaken{lastSync: lastSync, now: now, marker: syncs[rng.IntN(len(syncs))]}
	worst := rng.IntN(2) == 0
	image := kill.build(t, rng, worst)
	acknowledgedKeys := workload.boxKeys(node.kv)
	letGo()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	reach.rounds++
	for name := range image {
		if _, existed := lastSync[name]; strings.HasSuffix(name, ".mem") && !existed {
			reach.laterLog++
			break
		}
	}
	imageDir := t.TempDir()
	writeStoreImage(t, imageDir, image)
	copyNodeExceptStore(t, dir, imageDir)
	if workload.boxKeys(openImageStoreAlone(t, imageDir)) < acknowledgedKeys {
		reach.holed++
	}

	restarted := openNodeWithMemtable(t, imageDir, 8)
	workload.requireState(t, restarted, fmt.Sprintf("seed %d, worst %v, held %v, %d acknowledged operations", seed, worst, held, workload.acked))
}

// boxKeys counts the keys of the Box bucket across the pairs of the three documents in kv.
func (w *ackedWorkload) boxKeys(kv storage.KV) int {
	w.t.Helper()
	total := 0
	for _, docID := range nodePropertyDocs {
		slot, err := PlacementOf(u30iDB, "Box", docID)
		if err != nil {
			w.t.Fatal(err)
		}
		total += scopeKeys(w.t, kv, slot, w.dbID, w.boxID)
	}
	return total
}

// holdFlusher holds the flusher of the node store at dir in front of its next flush until the
// returned function runs (badger.SetFlushTestHook); the memtable stays in memory and its log on
// disk, the only copy of its commits. It runs at the latest when the test ends, before the node
// closes, and a hold that lasts a minute lets go by itself.
func holdFlusher(t *testing.T, dir string) (letGo func()) {
	t.Helper()
	storeDir := filepath.Join(dir, "badger")
	release := make(chan struct{})
	var once sync.Once
	letGo = func() { once.Do(func() { close(release) }) }
	restore := badger.SetFlushTestHook(func(db *badger.DB) {
		if filepath.Clean(db.Opts().Dir) != storeDir {
			return
		}
		select {
		case <-release:
		case <-time.After(time.Minute):
		}
	})
	t.Cleanup(func() {
		letGo()
		restore()
	})
	return letGo
}

// faultPointRun is the fault-injection proof's workload up to a fault point: a warm store, a sync,
// and what the case adds.
type faultPointRun struct {
	dir      string
	node     *Node
	workload *ackedWorkload
	lastSync storeimage.Capture
	letGo    func()
}

func startFaultPointRun(t *testing.T, seed uint64) *faultPointRun {
	t.Helper()
	dir := t.TempDir()
	node := openNodeWithMemtable(t, dir, 8)
	workload := newAckedWorkload(t, node, rand.New(rand.NewPCG(seed, 0x0827)))
	workload.warmFirstFlush(dir)
	if err := node.kv.Sync(); err != nil {
		t.Fatal(err)
	}
	return &faultPointRun{dir: dir, node: node, workload: workload, lastSync: takeStore(t, dir), letGo: func() {}}
}

// restartAndCheck stops the node, builds the worst legal image of a kill at the instant now was
// taken (the logs the last sync knew cut at what it made durable, a newer one whole) and checks
// the restarted node against the model of everything acknowledged, including what was
// acknowledged after the kill instant: the node's own log carries those.
func (r *faultPointRun) restartAndCheck(t *testing.T, now storeimage.Capture, label string) {
	t.Helper()
	kill := crashImageTaken{lastSync: r.lastSync, now: now, marker: r.lastSync}
	image := kill.build(t, nil, true)
	r.letGo()
	if err := r.node.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := restartOn(t, r.dir, image)
	r.workload.requireState(t, restarted, fmt.Sprintf("%s, %d acknowledged operations", label, r.workload.acked))
}

// TestACrashAtAFaultPointOfASyncOrAFlushLosesNoAckedWrite is BUG-0827's fault-injection proof at
// node level, built on the store's own fault hooks (badger.SetSyncTestHooks, badger.SetFlushStepHook):
// the store is imaged at the instant a store sync has captured its memtables and msynced nothing,
// and at each step of a flush (table synced, named, log unlinked, directory synced, table in
// level 0), with writes acknowledged before the sync, between the sync's start and the kill, and
// after the rotation. The restarted node must hold exactly the acknowledged operations once.
//
// What this is not: a real I/O error on msync (a device-mapper error target needs root and a
// block device, and the hooks cannot make an msync fail), and writeback order under memory
// pressure. Those two stay unbuilt and the bug file says so.
func TestACrashAtAFaultPointOfASyncOrAFlushLosesNoAckedWrite(t *testing.T) {
	t.Run("a store sync that captured its memtables and has synced nothing", func(t *testing.T) {
		run := startFaultPointRun(t, 1)
		run.letGo = holdFlusher(t, run.dir)
		run.workload.operations(6)
		parked, released := make(chan struct{}), make(chan struct{})
		var parkOnce, releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(released) }) }
		restore := badger.SetSyncTestHooks(badger.SyncTestHooks{AfterCapture: func() {
			parkOnce.Do(func() {
				close(parked)
				<-released
			})
		}})
		t.Cleanup(func() {
			release()
			restore()
		})
		syncDone := make(chan error, 1)
		go func() { syncDone <- run.node.kv.Sync() }()
		select {
		case <-parked:
		case <-time.After(vouchedTestTimeout):
			t.Fatal("SCENARIO NOT REACHED: the store sync never reached the point after it captured the memtables")
		}
		// Writes continue while the sync waits: the memtable rotates, later writes go to a new log.
		run.workload.fillUntilRotation(run.dir)
		run.workload.operations(6)
		now := takeStore(t, run.dir)
		// The hooks go back only after the sync returned: it reads them until its last step.
		release()
		if err := <-syncDone; err != nil {
			t.Fatal(err)
		}
		restore()
		run.restartAndCheck(t, now, "kill inside DB.Sync after its capture")
	})

	steps := []badger.FlushStep{badger.FlushTableSynced, badger.FlushTableNamed, badger.FlushLogUnlinked,
		badger.FlushDirectorySynced, badger.FlushTableInLevelZero}
	for _, step := range steps {
		t.Run("a flush at the step "+string(step), func(t *testing.T) {
			run := startFaultPointRun(t, 2)
			run.workload.operations(6)
			storeDir := filepath.Join(run.dir, "badger")
			images := make(chan storeimage.Capture, 1)
			var once sync.Once
			t.Cleanup(badger.SetFlushStepHook(func(at badger.FlushStep, db *badger.DB) {
				if at != step || filepath.Clean(db.Opts().Dir) != storeDir {
					return
				}
				once.Do(func() {
					now, err := storeimage.Take(storeDir)
					if err != nil {
						t.Errorf("copying the store at the flush step %q: %v", step, err)
						close(images)
						return
					}
					images <- now
				})
			}))
			// Writes in the log the last sync knew, then until the flush of its memtable reaches the step.
			run.workload.fillUntilRotation(run.dir)
			run.workload.operations(6)
			var now storeimage.Capture
			deadline := time.After(vouchedTestTimeout)
			for fill := 0; now == nil; fill++ {
				select {
				case captured, ok := <-images:
					if !ok {
						t.Fatal("the image at the flush step was not taken")
					}
					now = captured
					continue
				case <-deadline:
					t.Fatalf("SCENARIO NOT REACHED: no flush reached the step %q", step)
				default:
				}
				if fill < 200 {
					run.workload.fillUntilRotation(run.dir)
				} else {
					time.Sleep(10 * time.Millisecond)
				}
			}
			run.workload.operations(4)
			run.restartAndCheck(t, now, "kill at the flush step "+string(step))
		})
	}
}
