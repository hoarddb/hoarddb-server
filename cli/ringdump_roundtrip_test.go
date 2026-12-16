package cli

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/internal/dumpcheck"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// roundTripClients dials every member of a test cluster as root.
func roundTripClients(t *testing.T, nodes []*ringJoinNode) []*ringclient.Client {
	t.Helper()
	clients := make([]*ringclient.Client, len(nodes))
	for index, node := range nodes {
		clients[index] = ringUsersDial(t, node.driver, "root", dumpClusterPassword, 30*time.Second)
	}
	return clients
}

// roundTripOracle is the cluster read back as canonical text through the members given.
func roundTripOracle(t *testing.T, members []*ringclient.Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var text bytes.Buffer
	if err := (dumpcheck.Oracle{Members: members}).Read(ctx, &text); err != nil {
		t.Fatalf("the oracle could not read the cluster: %v", err)
	}
	return text.String()
}

// seedRoundTripExtras adds what the seeder does not: a document of 15 MiB (in database "one") and
// one more of 15 MiB, a queue element of 1,023 KiB, and a link whose target is dropped.
func seedRoundTripExtras(t *testing.T, clients []*ringclient.Client) {
	t.Helper()
	client := clients[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	must := func(what string, write func() error) {
		t.Helper()
		if err := retrySeedWrite(write); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	must("creating Extras", func() error {
		_, err := client.CreateBucket(ctx, "three", "Extras", []ringclient.FieldDecl{{Name: "Text", Type: "string"}, {Name: "Log", Type: "fifoStore"}})
		return err
	})
	extras := client.Bucket("three", "Extras")
	// A document of 16 MiB or more is not replicated (the peer link refuses the frame: the
	// copies turn suspect and the next writes answer applied_degraded), so the 15 MiB document
	// goes into a database of one copy. The limit is the server's (build report, finding).
	must("creating Huge", func() error {
		_, err := client.CreateBucket(ctx, "one", "Huge", []ringclient.FieldDecl{{Name: "Text", Type: "string"}})
		return err
	})
	upsertDocumentOverTheForwardLimitRingClient(ctx, t, client.Bucket("one", "Huge"), "huge", 15<<20)
	for id, size := range map[string]int{"near": 15 << 20, "tiny": 4} {
		must("storing "+id, func() error {
			_, err := extras.Upsert(ctx, id, ringclient.Doc{"Text": strings.Repeat("q", size)})
			return err
		})
	}
	element := bson.D{{Key: "pad", Value: strings.Repeat("e", 1023<<10-64)}}
	must("pushing the large element", func() error {
		count, err := extras.StoreCount(ctx, "tiny", "Log")
		if err != nil || count > 0 {
			return err
		}
		_, err = extras.Push(ctx, "tiny", "Log", element)
		return err
	})
	must("creating Target", func() error {
		_, err := client.CreateBucket(ctx, "three", "Target", []ringclient.FieldDecl{{Name: "Name", Type: "string"}})
		return err
	})
	must("creating Linker", func() error {
		_, err := client.CreateBucket(ctx, "three", "Linker", []ringclient.FieldDecl{{Name: "Name", Type: "string"}, {Name: "Members", Type: "hashStore", Of: "Target"}})
		return err
	})
	linker := client.Bucket("three", "Linker")
	must("storing a linker", func() error {
		_, err := linker.Upsert(ctx, "l1", ringclient.Doc{"Name": "l1"})
		return err
	})
	must("putting a member", func() error {
		_, err := linker.Put(ctx, "l1", "Members", "ada", bson.D{{Key: "Name", Value: "ada"}})
		return err
	})
	// A drop rewrites the declaration and cannot be forwarded: only the member that owns it
	// accepts it, so each member is tried.
	dropped := false
	var lastErr error
	for attempt := 0; attempt < 60 && !dropped; attempt++ {
		for _, member := range clients {
			if lastErr = member.DropBucket(ctx, "three", "Target", "Target"); lastErr == nil {
				dropped = true
				break
			}
		}
		if !dropped {
			time.Sleep(time.Second)
		}
	}
	if !dropped {
		t.Fatalf("no member accepted the drop of Target in a minute; the last refusal: %v", lastErr)
	}
}

// TestRoundTripKeepsEverythingAUserStored is T1 (without users): databases at one, two and
// three copies on three members, every scalar type, all six store fields, aggregates, a link,
// two documents of 15 MiB, a queue element of 1,023 KiB and a link to a
// dropped bucket. A dump through one member restores into a fresh three-member ring, and an
// oracle that reads both rings through every member (never the file) must find them equal,
// apart from the dropped link, which restore creates without its link (spec 4.3).
// roundTripIdleTimeoutSeconds is the source cluster's idle limit in the round-trip test, well
// under the time the dump, the target start and the restore take together.
const roundTripIdleTimeoutSeconds = 30

func TestRoundTripKeepsEverythingAUserStored(t *testing.T) {
	if testing.Short() {
		t.Skip("runs two three-member clusters and moves about 100 MiB of documents")
	}
	// A short idle limit on the source makes any client this test leaves idle through the dump,
	// the target start and the restore fail its next call (BUG-1163); the default 300 s hides it.
	source := startDumpCluster(t, dumpClusterOptions{advertise: true, idleTimeoutSeconds: roundTripIdleTimeoutSeconds})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	for index, database := range []string{"one", "two", "three"} {
		// A client per step, dialled just before it is used: the server closes one left idle
		// past its idle limit, and ringclient does not redial (BUG-1163).
		seeder := &dumpcheck.Seeder{Client: ringUsersDial(t, source[index].driver, "root", dumpClusterPassword, 30*time.Second), Database: database, Copies: int32(index + 1), Documents: 300, Log: &bytes.Buffer{}}
		if _, err := seeder.Seed(ctx); err != nil {
			t.Fatalf("seeding %s: %v", database, err)
		}
	}
	seedRoundTripExtras(t, roundTripClients(t, source))

	file := filepath.Join(t.TempDir(), "everything.hoarddump")
	if code, stdout, stderr := dumpThroughMember(t, source[1].driver, "--out", file); code != ExitOK {
		t.Fatalf("dump through node-b: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if entry := leftOutEntryNamed(t, file, leftOutDeadLink); entry == nil || len(entry.Where) != 1 || entry.Where[0] != "three.Linker.Members" {
		t.Fatalf("the dump's dead-link entry is %+v, want three.Linker.Members", entry)
	}

	target := startDumpCluster(t, dumpClusterOptions{advertise: true})
	if code, stdout, stderr := restoreThroughMember(t, target[2].driver, file); code != ExitOK {
		t.Fatalf("restore through node-c: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	targetClients := roundTripClients(t, target)

	// The source says a dead link's target is <unavailable>; the restored field has none.
	const deadOf = `of="<unavailable>"`
	want := roundTripOracle(t, roundTripClients(t, source))
	if strings.Count(want, deadOf) != 1 {
		t.Fatalf("the source reads %d dead links, want 1:\n%s", strings.Count(want, deadOf), firstLinesContaining(want, "Linker"))
	}
	want = strings.Replace(want, deadOf, `of=""`, 1)
	got := roundTripOracle(t, targetClients)
	if got != want {
		t.Fatalf("the restored cluster reads differently from the source:\n%s", firstDifference(want, got))
	}

	// The oracle must look at every member: plant a missing document on the share of
	// node-c, which a reader of node-a alone would never see.
	aBefore := roundTripOracle(t, targetClients[:1])
	planted := firstDocumentOn(t, targetClients[2], "one", "Big")
	// Its own budget: the seeding context above has already spent most of its ten minutes on a
	// loaded host by the time the dump and restore are done.
	plantCtx, cancelPlant := context.WithTimeout(context.Background(), time.Minute)
	defer cancelPlant()
	if _, err := targetClients[0].Bucket("one", "Big").Delete(plantCtx, planted); err != nil {
		t.Fatalf("planting a missing document %s: %v", planted, err)
	}
	if roundTripOracle(t, targetClients) == want {
		t.Errorf("the oracle on every member missed the document %s deleted from node-c's share", planted)
	}
	if roundTripOracle(t, targetClients[:1]) != aBefore {
		t.Errorf("the planted document %s is on node-a's share, so the check does not show what an oracle on node-a alone misses", planted)
	}
}

// firstDocumentOn is the id of the first document one member lists, which is a document of
// the slots that member owns.
func firstDocumentOn(t *testing.T, member *ringclient.Client, database, bucket string) string {
	t.Helper()
	page, err := member.Bucket(database, bucket).List(context.Background(), nil, ringclient.PageRequest{Limit: 1})
	if err != nil || len(page.Entries) == 0 {
		t.Fatalf("listing %s.%s on one member: %v (%d entries)", database, bucket, err, len(page.Entries))
	}
	return page.Entries[0].ID
}

// firstLinesContaining is the lines of text with the word, for a failure message.
func firstLinesContaining(text, word string) string {
	var found []string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, word) && len(found) < 10 {
			found = append(found, line)
		}
	}
	return strings.Join(found, "\n")
}

// firstDifference names the first line two oracle texts disagree on.
func firstDifference(want, got string) string {
	wantLines, gotLines := strings.Split(want, "\n"), strings.Split(got, "\n")
	for index := 0; index < len(wantLines) || index < len(gotLines); index++ {
		var wantLine, gotLine string
		if index < len(wantLines) {
			wantLine = wantLines[index]
		}
		if index < len(gotLines) {
			gotLine = gotLines[index]
		}
		if wantLine != gotLine {
			return fmt.Sprintf("line %d: source %q, restored %q", index+1, wantLine, gotLine)
		}
	}
	return "no differing line"
}

// upsertDocumentOverTheForwardLimitRingClient is upsertDocumentOverTheForwardLimit on the older
// client: this file reads the cluster back through internal/dumpcheck, which D7 keeps on
// ringclient until restore needs it (C3).
func upsertDocumentOverTheForwardLimitRingClient(ctx context.Context, t *testing.T, bucket *ringclient.Bucket, prefix string, size int) string {
	t.Helper()
	text := strings.Repeat("q", size)
	for attempt := range 40 {
		id := fmt.Sprintf("%s-%d", prefix, attempt)
		if _, err := bucket.Upsert(ctx, id, ringclient.Doc{"Text": text}); err == nil {
			return id
		}
	}
	t.Fatalf("no id of %s-0 to %s-39 is owned by the member written through", prefix, prefix)
	return ""
}
