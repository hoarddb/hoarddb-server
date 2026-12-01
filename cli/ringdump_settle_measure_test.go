package cli

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestMeasureTheSettleCost is the measurement of build step B2, not a gate: it runs only when
// HOARDDB_MEASURE_SETTLE is set (to "one" for one node at one copy, "three" for three members at
// three copies), because it seeds HOARDDB_MEASURE_ENTITIES entities (default 10,000) with two
// queue fields each and holds no lease. It logs the wall time of a dump with and without
// --settle-queues at --parallel 1 and 8, and the p50 and p99 of 300 single acks, which the
// build report extrapolates to 10^6 entities (spec 8).
func TestMeasureTheSettleCost(t *testing.T) {
	layout := os.Getenv("HOARDDB_MEASURE_SETTLE")
	if layout == "" {
		t.Skip("set HOARDDB_MEASURE_SETTLE=one or three to measure the settle cost")
	}
	entities := 10000
	if text := os.Getenv("HOARDDB_MEASURE_ENTITIES"); text != "" {
		parsed, err := strconv.Atoi(text)
		if err != nil {
			t.Fatalf("HOARDDB_MEASURE_ENTITIES=%q: %v", text, err)
		}
		entities = parsed
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Minute)
	defer cancel()
	var login []string
	var clients []*ringclient.Client
	copies := int32(1)
	if layout == "three" {
		nodes := startDumpCluster(t, dumpClusterOptions{advertise: true})
		clients = roundTripClients(t, nodes)
		login, copies = dumpClusterLogin(nodes[1].driver), 3
	} else {
		addr, client := newRingTestHost(t)
		clients, login = []*ringclient.Client{client}, ringIngestLogin(addr)
	}
	if _, err := clients[0].CreateDatabase(ctx, "m", copies); err != nil {
		t.Fatal(err)
	}
	if err := retrySeedWrite(func() error {
		_, err := clients[0].CreateBucket(ctx, "m", "Q", []ringclient.FieldDecl{{Name: "Name", Type: "string"}, {Name: "A", Type: "fifoStore"}, {Name: "B", Type: "lifoStore"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	bucket := clients[0].Bucket("m", "Q")
	seedStart := time.Now()
	var group sync.WaitGroup
	failures := make(chan error, 8)
	for worker := range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := worker; index < entities; index += 8 {
				id := fmt.Sprintf("e%07d", index)
				if err := retrySeedWrite(func() error { _, err := bucket.Upsert(ctx, id, ringclient.Doc{"Name": id}); return err }); err != nil {
					failures <- fmt.Errorf("seeding %s: %w", id, err)
					return
				}
			}
		}()
	}
	group.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	t.Logf("layout %s: seeded %d entities (two queue fields, no lease) in %v", layout, entities, time.Since(seedStart).Round(time.Second))

	var acks []time.Duration
	for index := range 300 {
		id := fmt.Sprintf("e%07d", index*(entities/300))
		var lease [16]byte
		lease[0] = byte(index)
		start := time.Now()
		if _, err := bucket.Ack(ctx, id, "A", lease); err != nil {
			t.Fatalf("a single ack: %v", err)
		}
		acks = append(acks, time.Since(start))
	}
	slices.Sort(acks)
	t.Logf("layout %s: one ack p50 %v, p99 %v (300 acks)", layout, acks[len(acks)/2], acks[len(acks)*99/100])

	for _, parallel := range []string{"1", "8"} {
		for _, settle := range []bool{false, true} {
			args := []string{"--out", filepath.Join(t.TempDir(), "m.hoarddump"), "--parallel", parallel}
			if settle {
				args = append(args, "--settle-queues")
			}
			start := time.Now()
			// Not runRingDumpForTest: its 5 minute context is shorter than a settle at three copies.
			var out, errOut bytes.Buffer
			code := runRingDump(ctx, append(args, login...), ringDumpEnv{stdout: &out, stderr: &errOut})
			stdout, stderr := out.String(), errOut.String()
			elapsed := time.Since(start)
			if code != ExitOK {
				t.Fatalf("dump (parallel %s, settle %v): exit %d\nstdout: %s\nstderr: %s", parallel, settle, code, stdout, stderr)
			}
			t.Logf("layout %s: dump --parallel %s settle=%v took %v for %d entities", layout, parallel, settle, elapsed.Round(time.Millisecond), entities)
		}
	}
}
