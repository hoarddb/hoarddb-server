package wire

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/internal/storeimage"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The invariant of the armed log cut (BUG-0829): after any armed cut, and any crash or restart after
// it, every acknowledged write reads back on this node and a scan from the log's first retained
// sequence meets no hole. This test holds the two clauses a single node can show, over a seeded
// random schedule of writes, failed writes, cuts, restarts and crashes. A crash is the image of a
// kill: the store's files and the log as they are at one instant, opened by a new node, which keeps
// of the store only what its last sync vouched for.

var (
	logCutSeed   = flag.Uint64("logcut-seed", 0, "TestNoAcknowledgedWriteIsLostAcrossRandomCuts: the seed, 0 for one from the clock")
	logCutRounds = flag.Int("logcut-rounds", 200, "TestNoAcknowledgedWriteIsLostAcrossRandomCuts: the number of rounds")
)

// cutInvariantDatabases are written differently: cold once at the start, faded during the first
// third of the rounds, busy throughout.
var cutInvariantDatabases = []string{"cold", "faded", "busy"}

const cutInvariantIDs = 30 // per database: few enough that a pair is written again and again

// cutWritten is what the model knows of one document: the value of its last acknowledged write, and
// the values of the writes after it that returned an error, which the node may or may not apply.
type cutWritten struct {
	acked   string
	pending []string
}

type cutInvariantRun struct {
	t       *testing.T
	rng     *rand.Rand
	dir     string
	node    *Node
	fault   *cutStageFault
	applier *clampFailSlot
	docs    map[string]*cutWritten // "database/id"
	next    int
	removal *cutRemovalImages
	// imagesDir holds the run's images. It is made when the run starts, so that an image taken under the
	// log's lock creates its directory without a call that can fail the test.
	imagesDir string
	// What the run reached, so a green run that cut nothing is told apart.
	removed, cuts, images, imagesInCut, imagesInRemoval, failedApplies, stranded int
	// policies draws the automatic pass's policy and which cut rounds run a pass, from a source of its own so the
	// seeds of the armed rounds keep their schedules (BUG-0829). passes and passRemoved say what the pass rounds
	// reached.
	policies            *rand.Rand
	passes, passRemoved int
}

// cutUnlinked is a segment the cut has unlinked and no directory fsync has made that durable yet: what
// a power cut at this instant may bring back.
type cutUnlinked struct {
	name  string
	bytes []byte
}

// cutRemovalImages takes power-cut images inside a removal (BUG-0829): right after a segment's unlink
// returns and before the directory fsync that makes it durable, one image with every unlink kept, and one
// per unlink not yet durable with that segment's bytes put back. A real filesystem brings back the last
// unlink if the fsync never ran; the images that bring back an earlier one while a later one stays gone
// are a stricter model than a journaling filesystem (ext4, XFS) produces, and they are what shows a
// removal made durable after the next one started.
type cutRemovalImages struct {
	mu        sync.Mutex
	run       *cutInvariantRun
	capturing bool
	pending   []cutUnlinked
	images    []string
	// failure is the first image that could not be taken inside a removal. The removal runs under the log's
	// lock, so the test is failed with it only after the attempt has returned.
	failure error
}

// wrap is storage.WrapWALRemovalForTest's function. A removal runs under the log's lock on the attempt's
// goroutine, which is the test's (cutInvariantRun.attempt), so the images are taken there.
func (c *cutRemovalImages) wrap(op, path string, call func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.capturing {
		return call()
	}
	switch op {
	case "syncDir":
		err := call()
		if err == nil && path == filepath.Join(c.run.dir, "wal") {
			c.pending = nil
		}
		return err
	case "remove":
		name := filepath.Base(path)
		if strings.HasPrefix(name, "wal_spare") || filepath.Dir(path) != filepath.Join(c.run.dir, "wal") {
			return call()
		}
		bytes, readErr := os.ReadFile(path)
		if err := call(); err != nil || readErr != nil {
			return err
		}
		c.pending = append(c.pending, cutUnlinked{name: name, bytes: bytes})
		// The removal runs under the log's lock. A t.Fatal here ends the test's goroutine with the lock held
		// and the cleanup's Node.Close then waits on it until the run's timeout, so a failed image is kept
		// for the round to report once the attempt has returned.
		if c.failure != nil {
			return nil
		}
		images, err := c.imagesNow()
		if err != nil {
			c.failure = err
			return nil
		}
		c.images = append(c.images, images...)
		return nil
	}
	return call()
}

// imagesNow takes the images of a power cut at this instant: one with every unlink kept, and one per unlink
// not yet durable with that segment put back.
func (c *cutRemovalImages) imagesNow() ([]string, error) {
	kept, err := c.run.imageOrError()
	if err != nil {
		return nil, err
	}
	images := []string{kept}
	for _, unlinked := range c.pending {
		image, err := c.run.imageOrError()
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(image, "wal", unlinked.name), unlinked.bytes, 0o600); err != nil {
			return nil, fmt.Errorf("putting segment %s back into the image: %w", unlinked.name, err)
		}
		images = append(images, image)
	}
	return images, nil
}

// open opens a node on the run's directory and installs the faults a round may arm.
func (r *cutInvariantRun) open() {
	r.t.Helper()
	// A policy with a window of 0 to a second and a cap from three 4 KiB segments up; the retention tick is an hour
	// apart so that only the rounds' own passes run.
	policy := &LogPolicy{Window: time.Duration(r.policies.IntN(5)) * 250 * time.Millisecond, MaxBytes: int64(3+r.policies.IntN(6)) * (4 << 10)}
	node, err := OpenNode(context.Background(), vouchedTestConfig(r.t, NodeConfig{Dir: r.dir, MemTableMB: 8, LogPolicy: policy, RetentionCheck: time.Hour}))
	if err != nil {
		r.t.Fatalf("the open refused: %v", err)
	}
	r.t.Cleanup(func() { _ = node.Close() })
	node.SetLogSegmentBytes(4 << 10)
	documents, ok := node.writer.cfg.Applier.(*DocumentApplier)
	if !ok {
		r.t.Fatalf("the node's applier is %T, want *DocumentApplier", node.writer.cfg.Applier)
	}
	r.applier = &clampFailSlot{DocumentApplier: documents}
	node.writer.cfg.Applier = r.applier
	if r.rng.IntN(2) == 0 {
		// Half the lives order on the locked path, where a failed advance strands a record.
		node.writer.cfg.Advancer = lockedPathOnly{node.writer.cfg.Advancer}
	}
	r.node = node
}

// write upserts one document with a value no other write carries and records the answer.
func (r *cutInvariantRun) write(database, id string) error {
	r.next++
	value := fmt.Sprintf("v%d", r.next)
	key := database + "/" + id
	doc := r.docs[key]
	if doc == nil {
		doc = &cutWritten{}
		r.docs[key] = doc
	}
	_, err := r.node.Upsert(context.Background(), database, "User", u30iUser(id, value, 1))
	if err != nil {
		doc.pending = append(doc.pending, value)
		return err
	}
	doc.acked, doc.pending = value, nil
	return nil
}

// target picks a database the round may write and one of its ids.
func (r *cutInvariantRun) target(round int) (database, id string) {
	database = "busy"
	if round < *logCutRounds/3 && r.rng.IntN(2) == 0 {
		database = "faded"
	}
	return database, fmt.Sprintf("d%d", r.rng.IntN(cutInvariantIDs))
}

func (r *cutInvariantRun) burst(round, count int) { r.burstAvoiding(round, count, -1) }

// burstAvoiding is burst without a write to the slot avoid, so a record stranded there stays so.
func (r *cutInvariantRun) burstAvoiding(round, count, avoid int) {
	for range count {
		database, id := r.target(round)
		if int(r.node.slotOf(database, "User", id)) == avoid {
			continue
		}
		// A write to a pair an earlier failed write left fenced may be refused until its replay; the model
		// records it as not acknowledged.
		_ = r.write(database, id)
	}
}

// image takes the image of a kill at this instant into a new directory.
func (r *cutInvariantRun) image() string {
	r.t.Helper()
	imageDir, err := r.imageOrError()
	if err != nil {
		r.t.Fatal(err)
	}
	return imageDir
}

// imageOrError is image for a caller that must not end the test where it stands: the removal's wrap, which
// runs under the log's lock.
func (r *cutInvariantRun) imageOrError() (string, error) {
	store, err := storeimage.Take(filepath.Join(r.dir, "badger"))
	if err != nil {
		return "", err
	}
	// MkdirTemp under a directory the test made at its start, not t.TempDir, which fails the test by itself.
	imageDir, err := os.MkdirTemp(r.imagesDir, "image")
	if err != nil {
		return "", err
	}
	if err := storeimage.Write(filepath.Join(imageDir, "badger"), store); err != nil {
		return "", err
	}
	if err := copyNodeFilesExceptStore(r.dir, imageDir); err != nil {
		return "", err
	}
	r.images++
	return imageDir, nil
}

// crashInto drops the running node and goes on from the image, as after a kill and a restart.
func (r *cutInvariantRun) crashInto(imageDir, when string) {
	r.t.Helper()
	_ = r.node.CloseAbruptly() // the node of the abandoned timeline: its close proves nothing
	r.dir = imageDir
	r.open()
	r.verify(when)
}

// verify checks the invariant on the node just opened: every acknowledged write reads back, and the
// log reads from its first retained sequence to its last without a gap.
func (r *cutInvariantRun) verify(when string) {
	r.t.Helper()
	keys := make([]string, 0, len(r.docs))
	for key := range r.docs {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		doc := r.docs[key]
		database, id, _ := strings.Cut(key, "/")
		got, found := r.read(database, id, when)
		switch {
		case !found && doc.acked == "":
		case !found:
			r.t.Fatalf("%s: %s is gone; its last acknowledged write was %s", when, key, doc.acked)
		case got != doc.acked && !slices.Contains(doc.pending, got):
			r.t.Fatalf("%s: %s reads %s; its last acknowledged write was %q and the writes after it that failed were %v", when, key, got, doc.acked, doc.pending)
		}
	}
	first, err := r.node.wal.FirstSequenceChecked()
	if err != nil {
		r.t.Fatalf("%s: reading the log's first sequence: %v", when, err)
	}
	entries, err := r.node.wal.ReadFrom(first)
	if err != nil {
		r.t.Fatalf("%s: reading the log from its first retained sequence %d: %v", when, first, err)
	}
	for i, entry := range entries {
		if entry.Seq != first+uint64(i) {
			r.t.Fatalf("%s: the log has a hole: after log sequence %d comes %d", when, first+uint64(i)-1, entry.Seq)
		}
	}
	if last := r.node.wal.LastSequence(); len(entries) > 0 && entries[len(entries)-1].Seq != last {
		r.t.Fatalf("%s: the log reads through %d and its last sequence is %d", when, entries[len(entries)-1].Seq, last)
	}
}

// read returns a document's Name, retrying an answer that is neither the document nor NOT_FOUND:
// a pair whose replay is still running refuses for a moment.
func (r *cutInvariantRun) read(database, id, when string) (name string, found bool) {
	r.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		doc, err := r.node.Get(context.Background(), database, "User", id)
		if err == nil {
			return u30iString(r.t, doc, "Name"), true
		}
		var coded *cluster.Error
		if errors.As(err, &coded) && coded.Code == cluster.CodeNotFound {
			return "", false
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%s: %s/%s is not readable: %v", when, database, id, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// attempt runs one cut on the test's goroutine, so a stage function may write and take an image.
func (r *cutInvariantRun) attempt() {
	var outcome LogCutOutcome
	if r.policies.IntN(2) == 0 {
		// The automatic pass, as the tick runs it: Q from a retention view, then the attempt with it.
		view, err := r.node.wal.RetentionView()
		if err != nil {
			r.t.Fatalf("reading the retention view for a pass: %v", err)
		}
		policy, bounded := r.node.cfg.LogPolicy.keepFrom(view, time.Now())
		outcome, _ = r.node.attemptLogCut(context.Background(), cutRequest{pass: true, policy: policy, bounded: bounded})
		r.passes++
		r.passRemoved += outcome.Removed
	} else {
		outcome = r.node.AttemptLogCut(context.Background())
	}
	r.cuts++
	r.removed += outcome.Removed
}

// TestNoAcknowledgedWriteIsLostAcrossRandomCuts is the invariant test of the armed log cut. A failing
// seed reruns with -logcut-seed=<seed>.
func TestNoAcknowledgedWriteIsLostAcrossRandomCuts(t *testing.T) {
	seed := *logCutSeed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	t.Logf("seed %d, %d rounds (rerun with -logcut-seed=%d)", seed, *logCutRounds, seed)
	run := &cutInvariantRun{t: t, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), dir: t.TempDir(), imagesDir: t.TempDir(), docs: map[string]*cutWritten{}, policies: rand.New(rand.NewPCG(seed^0x70617373, seed))}
	// Before the first node opens, so no goroutine of a node reads the seams while they are set.
	run.fault = cutInstallStageFault(t)
	run.removal = &cutRemovalImages{run: run}
	t.Cleanup(storage.WrapWALRemovalForTest(run.removal.wrap))
	var onStage func(stage cutStage)
	cutOnStage(t, func(_ *Node, stage cutStage) {
		if onStage != nil {
			onStage(stage)
		}
	})
	run.open()
	ctx := context.Background()
	for _, database := range cutInvariantDatabases {
		if _, err := run.node.CreateDatabase(ctx, database); err != nil {
			t.Fatal(err)
		}
		if _, err := run.node.CreateBucket(ctx, database, "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range cutInvariantIDs {
		if err := run.write("cold", fmt.Sprintf("d%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	for round := range *logCutRounds {
		when := fmt.Sprintf("seed %d round %d", seed, round)
		switch pick := run.rng.IntN(100); {
		case pick < 44:
			run.burst(round, 3+run.rng.IntN(22))
		case pick < 52:
			// A write whose apply fails: its record is in the log, the pair is fenced, nothing is acknowledged.
			database, id := run.target(round)
			run.applier.slot.Store(uint32(run.node.slotOf(database, "User", id)) + 1)
			if run.write(database, id) != nil {
				run.failedApplies++
			}
			run.applier.slot.Store(0)
		case pick < 60:
			// A write whose advance fails after its record was appended: on the locked path the record is
			// stranded and the pair is not fenced.
			database, id := run.target(round)
			slot := run.node.slotOf(database, "User", id)
			run.fault.arm(slot)
			failed := run.write(database, id) != nil
			run.fault.slot.Store(0)
			if failed {
				run.stranded++
			}
			if failed && run.rng.IntN(3) != 0 {
				// The case the second condition of the quiet rule exists for: the log grows past the record
				// while its pair is left alone, a cut runs, and only then is the pair written again.
				run.burstAvoiding(round, 60+run.rng.IntN(60), int(slot))
				run.attempt()
				_ = run.write(database, id)
				if run.rng.IntN(2) == 0 {
					if err := run.node.Close(); err != nil {
						t.Fatalf("%s: closing the node: %v", when, err)
					}
					run.open()
					run.verify(when + ", a restart after a cut past a failed advance")
				}
			}
		case pick < 76:
			run.attempt()
		case pick < 82:
			// Writes that land after the pair locks were read and before the cut point is final.
			woken, fenced := false, run.rng.IntN(2) == 0
			onStage = func(stage cutStage) {
				if stage != cutLocked || woken {
					return
				}
				woken = true
				if !fenced {
					run.burst(round, 1+run.rng.IntN(12))
					return
				}
				// A write whose apply fails on a pair the sample has just read, then enough log to close
				// its segment: the record is the only copy of what its pair must replay, and only the
				// synced tail, read before the pairs, keeps the cut point below it.
				database, id := run.target(round)
				slot := run.node.slotOf(database, "User", id)
				run.applier.slot.Store(uint32(slot) + 1)
				if run.write(database, id) != nil {
					run.failedApplies++
				}
				run.applier.slot.Store(0)
				run.burstAvoiding(round, 60+run.rng.IntN(60), int(slot))
			}
			run.attempt()
			onStage = nil
			if fenced && run.rng.IntN(2) == 0 {
				if err := run.node.Close(); err != nil {
					t.Fatalf("%s: closing the node: %v", when, err)
				}
				run.open()
				run.verify(when + ", a restart after a cut with a failed apply behind its sample")
			}
		case pick < 88 && run.rng.IntN(2) == 0:
			// Power cuts inside the removals: every image taken between an unlink and its directory fsync,
			// opened one after the other, the run going on from the last.
			run.removal.mu.Lock()
			run.removal.capturing, run.removal.pending, run.removal.images = true, nil, nil
			run.removal.mu.Unlock()
			run.attempt()
			run.removal.mu.Lock()
			images, imageFailure := run.removal.images, run.removal.failure
			run.removal.capturing, run.removal.pending, run.removal.images = false, nil, nil
			run.removal.mu.Unlock()
			if imageFailure != nil {
				t.Fatalf("%s: taking the image of a power cut inside a removal: %v", when, imageFailure)
			}
			run.imagesInRemoval += len(images)
			for i, imageDir := range images {
				run.crashInto(imageDir, fmt.Sprintf("%s, a power cut inside a removal (image %d of %d)", when, i+1, len(images)))
			}
		case pick < 88:
			// A kill between two removals, or right after the last: the image is taken on the attempt's
			// goroutine, which is this one, at a removal chosen at random.
			imageDir, at, seen := "", 1+run.rng.IntN(3), 0
			onStage = func(stage cutStage) {
				if stage == cutRemoved {
					if seen++; seen == at {
						imageDir = run.image()
						run.imagesInCut++
					}
				}
			}
			run.attempt()
			onStage = nil
			if imageDir != "" {
				run.crashInto(imageDir, when+", a kill during the cut")
			}
		case pick < 91:
			run.crashInto(run.image(), when+", a kill")
		case pick < 94:
			if err := run.node.CloseAbruptly(); err != nil {
				t.Fatalf("%s: closing the node abruptly: %v", when, err)
			}
			run.open()
			run.verify(when + ", an abrupt close")
		default:
			if err := run.node.Close(); err != nil {
				t.Fatalf("%s: closing the node: %v", when, err)
			}
			run.open()
			run.verify(when + ", a restart")
		}
	}

	if err := run.node.Close(); err != nil {
		t.Fatal(err)
	}
	run.open()
	run.verify(fmt.Sprintf("seed %d, the end", seed))
	t.Logf("reach: %d cuts removed %d segments; %d kill images, %d of them during a cut, %d inside a removal; %d failed applies, %d failed advances",
		run.cuts, run.removed, run.images, run.imagesInCut, run.imagesInRemoval, run.failedApplies, run.stranded)
	if *logCutRounds >= 100 && run.removed == 0 {
		t.Fatalf("SCENARIO NOT REACHED: seed %d removed no segment in %d cuts", seed, run.cuts)
	}
	t.Logf("pass rounds: %d passes removed %d segments", run.passes, run.passRemoved)
	if *logCutRounds >= 100 && run.passRemoved == 0 {
		t.Fatalf("SCENARIO NOT REACHED: seed %d: %d automatic passes removed no segment", seed, run.passes)
	}
	if *logCutRounds >= 100 && run.imagesInRemoval == 0 {
		t.Fatalf("SCENARIO NOT REACHED: seed %d took no power-cut image inside a removal in %d cuts", seed, run.cuts)
	}
}
