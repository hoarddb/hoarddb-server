package seed_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	serverconfig "github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/seed"
	"github.com/hoarddb/hoarddb-server/seed/model"
	"github.com/hoarddb/hoarddb-server/server"
)

const testPassword = "seed-test-password-1"

// startServer starts one in-process hoarddb-server as a one-member cluster, the way a
// zero-config node starts one, and returns a client
// logged in as its first administrator. The ports are reserved by listening on port 0 and
// closing, because the service does not report the ports it bound; another process can take
// one in between, so a start that finds one in use is repeated on fresh ports and a fresh
// data directory.
func startServer(t *testing.T) *ring.Client {
	t.Helper()
	const attempts = 20
	var startErr error
	for range attempts {
		peerAddr, driverAddr := reserveSeedAddr(t), reserveSeedAddr(t)
		cfg := serverconfig.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		cfg.Server.NodeID = "node-a"
		cfg.Server.Listen = peerAddr
		cfg.TCP.Listen = driverAddr
		cfg.Cluster.Enabled = true
		// Metrics and audit bind or write addresses of their own, and a seed test needs
		// neither; both stay off so the only ports are the ones reserved here.
		cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
		service, err := server.NewService(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		// The cluster's first administrator comes from the node's root task, as cmd/server
		// arms it; seeding it directly is refused on a cluster member.
		if err := service.BootstrapUsers("admin", testPassword, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
			t.Fatal(err)
		}
		startErr = service.Start()
		if startErr == nil {
			t.Cleanup(func() {
				if err := service.Stop(); err != nil {
					t.Errorf("stopping the seeded one-node cluster: %v", err)
				}
			})
			dialContext, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			return dialSeedAdmin(t, dialContext, driverAddr)
		}
		// The next attempt starts on a fresh data directory: a start that founded its
		// cluster and then failed to bind would otherwise come back on another peer
		// address while its state still names the first one.
		if err := service.Stop(); err != nil {
			t.Logf("stopping the attempt that did not come up: %v", err)
		}
		if !errors.Is(startErr, syscall.EADDRINUSE) {
			t.Fatal(startErr)
		}
	}
	t.Fatalf("every one of %d loopback port pairs was taken before the server could bind it: %v", attempts, startErr)
	return nil
}

// reserveSeedAddr asks the kernel for a free loopback address and releases it.
func reserveSeedAddr(t *testing.T) string {
	t.Helper()
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// dialSeedAdmin dials the node and logs in as its first administrator, waiting while the
// root task commits that account: for a moment after the start the node answers that the
// cluster has no users yet.
func dialSeedAdmin(t *testing.T, ctx context.Context, addr string) *ring.Client {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		client, err := ring.Dial(ctx, ring.Options{Addr: addr, User: "admin", Password: testPassword, Insecure: true})
		if err == nil {
			t.Cleanup(func() {
				if closeErr := client.Close(); closeErr != nil {
					t.Errorf("closing the seed client: %v", closeErr)
				}
			})
			return client
		}
		if time.Now().After(deadline) {
			t.Fatalf("the one-node cluster on %s did not answer an admin login within 30 s: %v", addr, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// smallLayout is a layout capped at two elements per store (model.Options.ElementsPerStore), so a
// live seed takes seconds instead of the minute a whole layout needs on a busy host.
func smallLayout(t *testing.T, layout model.Layout) *model.Generator {
	t.Helper()
	gen, err := model.NewWith(layout, 1, 1, model.Options{ElementsPerStore: 2})
	if err != nil {
		t.Fatal(err)
	}
	return gen
}

func ledgerLayout(t *testing.T) *model.Generator { return smallLayout(t, model.Ledger) }

// TestSeedLoadsALayoutAndTwoDatabasesHoldTheSameData seeds a small ledger into two databases of
// one server and reads a document list and a store back from both: the data is the same, so the
// how-to pages' sample output does not depend on which run produced it.
func TestSeedLoadsALayoutAndTwoDatabasesHoldTheSameData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := startServer(t)
	seeder := seed.New([]*ring.Client{client}, seed.Options{Workers: 16})
	gen := ledgerLayout(t)
	for _, database := range []string{"first", "second"} {
		if _, err := seeder.Seed(ctx, gen, database, seed.NewProgress(nil)); err != nil {
			t.Fatalf("seeding %s: %v", database, err)
		}
	}
	counts := gen.Counts()
	for _, database := range []string{"first", "second"} {
		got, err := client.Bucket(database, "Account").Count(ctx, nil)
		if err != nil || got != counts["Account"] {
			t.Fatalf("%s holds %d accounts (error %v), want %d", database, got, err, counts["Account"])
		}
	}
	var texts [2][]string
	for i, database := range []string{"first", "second"} {
		page, err := client.Bucket(database, "Account").StoreList(ctx, "a17", "Invoices", 10, nil)
		if err != nil || len(page.Elements) == 0 {
			t.Fatalf("%s: Invoices of a17: %d elements, error %v", database, len(page.Elements), err)
		}
		for _, element := range page.Elements {
			texts[i] = append(texts[i], element.Lookup("number").StringValue())
		}
	}
	if !slices.Equal(texts[0], texts[1]) {
		t.Errorf("the same layout seeded twice holds different invoices:\n%v\n%v", texts[0], texts[1])
	}
}

// TestSeedRefusesABucketThatExistsAndNamesIt checks both entry points: Check before anything is
// written, and Seed itself, which must not write into a database that holds the layout.
func TestSeedRefusesABucketThatExistsAndNamesIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := startServer(t)
	seeder := seed.New([]*ring.Client{client}, seed.Options{Workers: 16})
	gen := ledgerLayout(t)
	if err := seeder.Check(ctx, gen, "demo"); err != nil {
		t.Fatalf("a database that does not exist must pass the check: %v", err)
	}
	if _, err := seeder.Seed(ctx, gen, "demo", seed.NewProgress(nil)); err != nil {
		t.Fatal(err)
	}
	var exists *seed.DatabaseExistsError
	if err := seeder.Check(ctx, gen, "demo"); !errors.As(err, &exists) || exists.Database != "demo" || !slices.Contains(exists.Buckets, "Account") {
		t.Fatalf("Check must name the buckets that exist: %v", err)
	}
	if _, err := seeder.Seed(ctx, gen, "demo", seed.NewProgress(nil)); !errors.As(err, &exists) {
		t.Fatalf("a second Seed must be refused with *DatabaseExistsError: %v", err)
	}
}

// TestSeedReusesADatabaseWhoseBucketsWereDropped covers the way out the refusal names: there is no
// drop database statement, so a database emptied bucket by bucket must be seedable again.
func TestSeedReusesADatabaseWhoseBucketsWereDropped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := startServer(t)
	seeder := seed.New([]*ring.Client{client}, seed.Options{Workers: 16})
	gen := ledgerLayout(t)
	if _, err := client.CreateDatabase(ctx, "emptied", 0); err != nil {
		t.Fatal(err)
	}
	if err := seeder.Check(ctx, gen, "emptied"); err != nil {
		t.Fatalf("an existing database with none of the layout's buckets must pass the check: %v", err)
	}
	if _, err := seeder.Seed(ctx, gen, "emptied", seed.NewProgress(nil)); err != nil {
		t.Fatalf("seeding into a database that exists and is empty: %v", err)
	}
}

// TestSeedLoadsEveryLayoutIntoOneServer seeds all five layouts, each into a database of its own, and
// checks every document count. It is the one test that touches every layout, so -short skips it.
func TestSeedLoadsEveryLayoutIntoOneServer(t *testing.T) {
	if testing.Short() {
		t.Skip("seeds all five layouts; skipped by -short")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	client := startServer(t)
	seeder := seed.New([]*ring.Client{client}, seed.Options{Workers: 16})
	for _, layout := range model.Layouts {
		gen := smallLayout(t, layout)
		database := "all_" + string(layout)
		if _, err := seeder.Seed(ctx, gen, database, seed.NewProgress(nil)); err != nil {
			t.Fatalf("seeding %s: %v", layout, err)
		}
		for bucket, want := range gen.Counts() {
			if strings.Contains(bucket, ".") {
				continue
			}
			if got, err := client.Bucket(database, bucket).Count(ctx, nil); err != nil || got != want {
				t.Errorf("%s.%s holds %d (error %v), want %d", database, bucket, got, err, want)
			}
		}
	}
}
