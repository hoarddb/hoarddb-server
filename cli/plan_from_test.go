package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// planFromLiveDatabase creates the example design on a real in-process server: a
// User with a scalar and two store fields, and a Post that names its author and
// carries a fifoStore of comments.
func planFromLiveDatabase(t *testing.T) (address string, client *ring.Client) {
	t.Helper()
	address, client = newRingDriverHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := client.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatalf("create database: %v", err)
	}
	if _, err := client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Age", Type: "int"},
		{Name: "Purchases", Type: "fifoStore"}, {Name: "Friends", Type: "hashStore"},
	}); err != nil {
		t.Fatalf("create bucket User: %v", err)
	}
	if _, err := client.CreateBucket(ctx, "app", "Post", []ring.FieldDecl{
		{Name: "Title", Type: "string"}, {Name: "AuthorId", Type: "string", Of: "User"},
		{Name: "Comments", Type: "fifoStore"},
	}); err != nil {
		t.Fatalf("create bucket Post: %v", err)
	}
	return address, client
}

// recordingPlanSource wraps a source and keeps the name of every call it makes.
type recordingPlanSource struct {
	inner planDatabaseSource
	calls []string
}

func (r *recordingPlanSource) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	r.calls = append(r.calls, "ShowBuckets "+database)
	return r.inner.ShowBuckets(ctx, database, page)
}

func (r *recordingPlanSource) CountDocuments(ctx context.Context, database, bucket string) (int64, error) {
	r.calls = append(r.calls, "CountDocuments "+database+"/"+bucket)
	return r.inner.CountDocuments(ctx, database, bucket)
}

func (r *recordingPlanSource) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	r.calls = append(r.calls, "DescribeBucket "+database+"/"+bucket)
	return r.inner.DescribeBucket(ctx, database, bucket)
}

// TestPlanFromExistingDatabase is spec T9: against a ring server with the design
// created, --from builds the model the equivalent model file holds, and the only
// calls it makes are the listing and the declarations. planDatabaseSource has no
// method that reads a document, so a document read cannot be made through it.
func TestPlanFromExistingDatabase(t *testing.T) {
	_, client := planFromLiveDatabase(t)
	source := &recordingPlanSource{inner: ringPlanSource{client: client}}
	got, err := planModelFromDatabase(context.Background(), source, planFromRequest{Database: "app", MaxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatalf("planModelFromDatabase: %v", err)
	}
	content, err := os.ReadFile("testdata/plan/from-database.model.json")
	if err != nil {
		t.Fatal(err)
	}
	want, err := LoadPlanModel(bytes.NewReader(content))
	if err != nil {
		t.Fatalf("the equivalent model file does not load: %v", err)
	}
	if err := ValidatePlanModel(want); err != nil {
		t.Fatalf("the equivalent model file is not valid: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("--from built a different model than the model file\n got: %+v\nwant: %+v", got, want)
	}
	wantCalls := []string{"ShowBuckets app", "DescribeBucket app/Post", "DescribeBucket app/User"}
	slices.Sort(source.calls[1:])
	if !slices.Equal(source.calls, wantCalls) {
		t.Fatalf("calls %v, want only %v", source.calls, wantCalls)
	}
}

// TestPlanFromRunsEndToEnd dials the live server with the connection flags the
// other verbs take and prints a plan from the declarations.
func TestPlanFromRunsEndToEnd(t *testing.T) {
	address, _ := planFromLiveDatabase(t)
	var stdout, stderr bytes.Buffer
	env := planEnv{ctx: context.Background(), stdin: strings.NewReader(""), stdout: &stdout, stderr: &stderr}
	code := runPlan([]string{"--from", "app", "--address", address, "--insecure", "--user", "root", "--password", "live-test-password", "--out", "-", "--no-input"}, env)
	if code != ExitOK {
		t.Fatalf("exit %d\nstderr: %s", code, stderr.String())
	}
	for _, want := range []string{"source: database", "Post: documents not counted", "User: documents not counted"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, stdout.String())
		}
	}
}

// planFromStub answers from tables, so a test can shape what a cluster says.
type planFromStub struct {
	buckets      []ring.BucketSummary
	declarations map[string]ring.BucketInfo
	showErr      error
	counts       map[string]int64
}

func (s planFromStub) ShowBuckets(context.Context, string, ring.PageRequest) (ring.BucketPage, error) {
	return ring.BucketPage{Buckets: s.buckets}, s.showErr
}

func (s planFromStub) CountDocuments(_ context.Context, database, bucket string) (int64, error) {
	return s.counts[database+"/"+bucket], nil
}

func (s planFromStub) DescribeBucket(_ context.Context, database, bucket string) (ring.BucketInfo, error) {
	return s.declarations[database+"/"+bucket], nil
}

// TestPlanFromAThreeMemberClusterPlansTheWholeDatabase: show buckets reads every
// owner of a slot and describe reads the declaration's own owner (BUG-0765), so a
// --from run through one member builds the whole database, and every member gives
// the same model. The reason the tool refused a cluster of more than one member
// stopped being true when that listing became complete.
func TestPlanFromAThreeMemberClusterPlansTheWholeDatabase(t *testing.T) {
	nodes := startDumpCluster(t, dumpClusterOptions{advertise: true})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	writer := ringDriverDial(t, nodes[0].driver, "root", dumpClusterPassword, 30*time.Second)
	if _, err := writer.CreateDatabase(ctx, "planfrom", 1); err != nil {
		t.Fatalf("create database: %v", err)
	}
	for index, bucket := range []string{"Order", "Post", "User"} {
		owner := ringDriverDial(t, nodes[index%len(nodes)].driver, "root", dumpClusterPassword, 30*time.Second)
		if err := retrySeedWrite(func() error {
			_, err := owner.CreateBucket(ctx, "planfrom", bucket, []ring.FieldDecl{
				{Name: "Name", Type: "string"}, {Name: "Purchases", Type: "fifoStore"},
			})
			return err
		}); err != nil {
			t.Fatalf("create bucket %s through %s: %v", bucket, nodes[index%len(nodes)].id, err)
		}
	}
	var first *PlanModel
	for _, node := range nodes {
		client := ringDriverDial(t, node.driver, "root", dumpClusterPassword, 30*time.Second)
		model, err := planModelFromDatabase(ctx, ringPlanSource{client: client}, planFromRequest{Database: "planfrom", MaxBuckets: defaultMaxBuckets})
		if err != nil {
			t.Fatalf("--from planfrom through %s: %v", node.id, err)
		}
		if got := planKindNames(model); got != "Order,Post,User" {
			t.Fatalf("--from planfrom through %s planned %q, want the database's three buckets", node.id, got)
		}
		if first == nil {
			first = model
			continue
		}
		if !reflect.DeepEqual(first, model) {
			t.Fatalf("the plan through %s differs from the one through %s\n got: %+v\nwant: %+v", node.id, nodes[0].id, model, first)
		}
	}
	if !slices.ContainsFunc(first.Kinds[0].Fields, func(field ModelField) bool {
		return field.Name == "Purchases" && field.Array != nil
	}) {
		t.Fatalf("the store field is not in the plan: %+v", first.Kinds[0].Fields)
	}
}

// TestPlanFromRefusesMoreThanMaxBuckets names the number to pass.
func TestPlanFromRefusesMoreThanMaxBuckets(t *testing.T) {
	stub := planFromStub{buckets: []ring.BucketSummary{{Name: "A"}, {Name: "B"}, {Name: "C"}}}
	_, err := planModelFromDatabase(context.Background(), stub, planFromRequest{Database: "app", MaxBuckets: 2})
	if err == nil || !strings.Contains(planRefusalText(err), "--max-buckets 3") {
		t.Fatalf("want a refusal naming --max-buckets 3, got %v", err)
	}
}

// TestPlanFromPassesTheServersRefusalThrough: a database that does not exist is
// the server's own sentence, with the plan's context in front.
func TestPlanFromPassesTheServersRefusalThrough(t *testing.T) {
	refusal := &ring.Error{Code: ringwire.CodeNotFound, Message: `Database "nope" not found. Run 'show databases' to list what exists`}
	_, err := planModelFromDatabase(context.Background(), planFromStub{showErr: refusal}, planFromRequest{Database: "nope", MaxBuckets: defaultMaxBuckets})
	var passed *ring.Error
	if !errors.As(err, &passed) || !strings.Contains(err.Error(), "Run 'show databases'") {
		t.Fatalf("the server's refusal was not passed through: %v", err)
	}
}

// TestPlanFromSkipsADroppingBucket: a bucket that is leaving is not advised on.
func TestPlanFromSkipsADroppingBucket(t *testing.T) {
	stub := planFromStub{
		buckets: []ring.BucketSummary{{Name: "Gone", State: "dropping"}, {Name: "Kept"}},
		declarations: map[string]ring.BucketInfo{"app/Kept": {Database: "app", Name: "Kept",
			Fields: []ring.FieldInfo{{Name: "_id_", Type: "string"}, {Name: "Name", Type: "string"}}}}}
	model, err := planModelFromDatabase(context.Background(), stub, planFromRequest{Database: "app", MaxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	if len(model.Kinds) != 1 || model.Kinds[0].Name != "Kept" {
		t.Fatalf("kinds %+v, want only Kept", model.Kinds)
	}
}

// TestPlanConnectionFlagsNeedFrom: a connection flag with no --from would be
// silently ignored by a command that is documented to connect to nothing.
func TestPlanConnectionFlagsNeedFrom(t *testing.T) {
	code, _, stderr := runPlanForTest(t, "", false, "testdata/plan/blog.model.json", "--address", "localhost:7433")
	if code != ExitUsage || !strings.Contains(stderr, "--address") || !strings.Contains(stderr, "--from") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

// planRefusalText is what a developer reads: the message and then the fix.
func planRefusalText(err error) string {
	var refusal *planRefusal
	if errors.As(err, &refusal) {
		return refusal.message + ". " + refusal.fix
	}
	return err.Error()
}

// TestPlanFromMissingDatabaseExitsLikeDump: the server answered and did not apply
// the request, which the exit-code table calls refused (2), as dump does for a
// missing database; a bad flag stays 1.
func TestPlanFromMissingDatabaseExitsLikeDump(t *testing.T) {
	refusal := &ring.Error{Code: ringwire.CodeNotFound, Message: `Database "nope" not found. Run 'show databases' to list what exists`}
	var stdout, stderr bytes.Buffer
	env := planEnv{database: planFromStub{showErr: refusal}, stdout: &stdout, stderr: &stderr}
	if code := runPlan([]string{"--from", "nope", "--out", "-"}, env); code != ExitRefused {
		t.Fatalf("exit %d, want %d (refused)\n%s", code, ExitRefused, stderr.String())
	}
	if !strings.Contains(stderr.String(), "Run 'show databases'") {
		t.Fatalf("the server's fix is not printed: %s", stderr.String())
	}
}

// TestPlanUsageNamesEveryReadOfFrom: --from sends the listing and the declarations,
// and the usage says so and claims no more.
func TestPlanUsageNamesEveryReadOfFrom(t *testing.T) {
	for _, want := range []string{"show buckets", "describe bucket"} {
		if !strings.Contains(planSynopsis, want) {
			t.Errorf("the usage does not name %q", want)
		}
	}
	for _, gone := range []string{"and nothing else", "topology"} {
		if strings.Contains(planSynopsis, gone) {
			t.Errorf("the usage still says %q, and --from makes two kinds of read", gone)
		}
	}
}

// TestPlanFromDefaultReadsNoCount: RING_COUNT walks every document of a bucket, so
// the default never asks for one.
func TestPlanFromDefaultReadsNoCount(t *testing.T) {
	_, client := planFromLiveDatabase(t)
	source := &recordingPlanSource{inner: ringPlanSource{client: client}}
	if _, err := planModelFromDatabase(context.Background(), source, planFromRequest{Database: "app", MaxBuckets: defaultMaxBuckets}); err != nil {
		t.Fatal(err)
	}
	for _, call := range source.calls {
		if strings.HasPrefix(call, "CountDocuments") {
			t.Fatalf("the default run counted: %v", source.calls)
		}
	}
}

// TestPlanFromCountFillsTheDocumentColumn: --count asks for one count per bucket,
// says first that it walks each bucket and how many, and the plan then prints the
// counts instead of "not counted".
func TestPlanFromCountFillsTheDocumentColumn(t *testing.T) {
	address, client := planFromLiveDatabase(t)
	ctx := context.Background()
	for index, id := range []string{"u1", "u2", "u3"} {
		if _, err := client.Bucket("app", "User").Insert(ctx, id, ring.Doc{"Name": "n" + id, "Age": int64(index)}); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	var stdout, stderr bytes.Buffer
	env := planEnv{ctx: ctx, stdin: strings.NewReader(""), stdout: &stdout, stderr: &stderr}
	code := runPlan([]string{"--from", "app", "--count", "--address", address, "--insecure", "--user", "root", "--password", "live-test-password", "--out", "-", "--no-input"}, env)
	if code != ExitOK {
		t.Fatalf("exit %d\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "walks every document of each of the 2 buckets") {
		t.Errorf("the count notice is missing:\n%s", stderr.String())
	}
	for _, want := range []string{"User: 3 documents (3 sampled)", "Post: 0 documents (0 sampled)"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, stdout.String())
		}
	}
	if strings.Contains(stdout.String(), "not counted") {
		t.Errorf("a counted plan says not counted:\n%s", stdout.String())
	}
}

// TestPlanCountNeedsFrom: --count with no database to count is refused.
func TestPlanCountNeedsFrom(t *testing.T) {
	code, _, stderr := runPlanForTest(t, "", false, "testdata/plan/blog.model.json", "--count")
	if code != ExitUsage || !strings.Contains(stderr, "--count") || !strings.Contains(stderr, "--from") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}
