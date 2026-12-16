package cli

import (
	"context"
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
)

func ddlResult(t *testing.T, statement string) (map[string]any, RingOutput) {
	t.Helper()
	session, _, ctx := resultFixture(t)
	return ddlResultOn(t, session, ctx, statement)
}

func TestJSONResultCreateDatabase(t *testing.T) {
	result, _ := ddlResult(t, "create database shop { replication_factor: 1 }")
	wantKeys(t, "create database", result, "database", "id", "replication_factor", "storage", "durability")
	if result["database"] != "shop" || result["replication_factor"] != float64(1) || result["storage"] != "disk" || result["durability"] != "durable" {
		t.Fatalf("result %v", result)
	}
	if id, _ := result["id"].(string); len(id) != 16 {
		t.Fatalf("id %v is not 16 hex digits", result["id"])
	}
}

func TestJSONResultCreateDatabaseBuffered(t *testing.T) {
	result, _ := ddlResult(t, "create database bulk { replication_factor: 1, durability: buffered }")
	if result["durability"] != "buffered" {
		t.Fatalf("durability %v, want buffered", result["durability"])
	}
}

func TestJSONResultAlterDatabaseFactor(t *testing.T) {
	session, _, ctx := resultFixture(t)
	result, _ := ddlResultOn(t, session, ctx, "alter database app { replication_factor: 2 }")
	wantKeys(t, "alter database", result, "database", "replication_factor", "was_replication_factor", "changed", "copies_ready", "copies_total")
	if result["replication_factor"] != float64(2) || result["was_replication_factor"] != float64(1) || result["changed"] != true ||
		result["copies_ready"] != float64(0) || result["copies_total"] != float64(16384) {
		t.Fatalf("result %v", result)
	}
	same, _ := ddlResultOn(t, session, ctx, "alter database app { replication_factor: 2 }")
	if same["changed"] != false {
		t.Fatalf("repeat changed %v, want false", same["changed"])
	}
}

func TestJSONResultAlterDatabaseDurable(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.syncedNodes = 3
	result, _ := ddlResultOn(t, session, ctx, "alter database app { durability: durable }")
	wantKeys(t, "alter database durable", result, "database", "durability", "synced_nodes")
	if result["durability"] != "durable" || result["synced_nodes"] != float64(3) {
		t.Fatalf("result %v", result)
	}
}

func TestJSONResultCreateBucket(t *testing.T) {
	result, output := ddlResult(t, "create bucket User in app { Name string, Purchases fifoStore }")
	wantKeys(t, "create bucket", result, "database", "bucket", "id", "state", "declaration_version", "fields")
	if result["database"] != "app" || result["bucket"] != "User" || result["state"] != "active" || result["declaration_version"] != float64(1) {
		t.Fatalf("result %v", result)
	}
	if result["id"] != "1f4a2c9b7de30015" {
		t.Fatalf("id %v", result["id"])
	}
	want := []any{map[string]any{"name": "Name", "type": "string"}, map[string]any{"name": "Purchases", "type": "fifoStore"}}
	if !reflect.DeepEqual(result["fields"], want) {
		t.Fatalf("fields %v, want %v (no _id_, no empty keys)", result["fields"], want)
	}
	if len(output.Lines) == 0 {
		t.Fatal("text lines vanished")
	}
}

func TestJSONResultCreateBucketLeadingZeroID(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.buckets["app.Alpha"].info.ID = 0xabc
	result, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	if result["id"] != "0000000000000abc" {
		t.Fatalf("id %v, want 0000000000000abc", result["id"])
	}
}

func TestJSONResultAlterBucket(t *testing.T) {
	session, _, ctx := resultFixture(t)
	result, _ := ddlResultOn(t, session, ctx, "alter bucket Alpha in app { add Age int }")
	wantKeys(t, "alter bucket", result, "database", "bucket", "id", "state", "declaration_version", "fields", "added", "dropped", "changed")
	if !reflect.DeepEqual(result["added"], []any{"Age"}) || !reflect.DeepEqual(result["dropped"], []any{}) || result["changed"] != true {
		t.Fatalf("result %v", result)
	}
	dropped, _ := ddlResultOn(t, session, ctx, "alter bucket Alpha in app { drop Age }")
	if !reflect.DeepEqual(dropped["dropped"], []any{"Age"}) || !reflect.DeepEqual(dropped["added"], []any{}) {
		t.Fatalf("drop result %v", dropped)
	}
	noop, _ := ddlResultOn(t, session, ctx, "alter bucket Alpha in app { add Name string }")
	if noop["changed"] != false {
		t.Fatalf("no-op changed %v, want false", noop["changed"])
	}
}

func TestJSONResultDropBucket(t *testing.T) {
	result, _ := ddlResult(t, "drop bucket Alpha in app")
	wantKeys(t, "drop bucket", result, "database", "bucket", "state")
	if result["state"] != "dropping" || result["database"] != "app" || result["bucket"] != "Alpha" {
		t.Fatalf("result %v", result)
	}
}

func TestJSONResultDescribeBucket(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	info := &fake.buckets["app.Alpha"].info
	info.Fields = append(info.Fields, ring.FieldInfo{ID: 2, Name: "Orders", Type: "fifoStore", Of: "Order"})
	info.Aggregates = []ring.AggregateInfo{{Store: "Orders", Kind: "sum", Field: "Total", State: "building"}}
	result, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	wantKeys(t, "describe bucket", result, "database", "bucket", "id", "state", "declaration_version", "fields")
	want := []any{map[string]any{"name": "Name", "type": "string"},
		map[string]any{"name": "Orders", "type": "fifoStore", "of": "Order",
			"aggregates": []any{map[string]any{"kind": "sum", "field": "Total", "state": "building"}}}}
	if !reflect.DeepEqual(result["fields"], want) {
		t.Fatalf("fields %v, want %v", result["fields"], want)
	}
}

func TestJSONResultDescribeBucketExpiry(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	info := &fake.buckets["app.Alpha"].info
	info.ExpireField = "Until"
	info.ExpireStores = []ring.ExpireStoreInfo{{Field: "Events", Path: "at"}}
	info.ExpirePending = 4
	info.ExpirePendingMore = true
	result, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	want := map[string]any{"field": "Until", "stores": []any{map[string]any{"field": "Events", "path": "at"}}, "pending": float64(4), "pending_more": true}
	if !reflect.DeepEqual(result["expires"], want) {
		t.Fatalf("expires %v, want %v", result["expires"], want)
	}
	info.ExpireField, info.ExpireStores, info.ExpirePending, info.ExpirePendingMore = "", nil, 0, false
	plain, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	if _, present := plain["expires"]; present {
		t.Fatalf("expires present with no expiry: %v", plain)
	}
}

func TestJSONResultEmptyFieldsIsNotNull(t *testing.T) {
	session, _, ctx := resultFixture(t)
	if _, err := session.Execute(ctx, "create bucket Bare in app { Name string }"); err != nil {
		t.Fatal(err)
	}
	result, _ := ddlResultOn(t, session, ctx, "alter bucket Bare in app { drop Name }")
	if !reflect.DeepEqual(result["fields"], []any{}) {
		t.Fatalf("fields %v, want []", result["fields"])
	}
}

// TestEveryCoreVerbHasAResult: a verb may be core only when its handler fills a non-empty Result, for
// every form of the statement.
func TestEveryCoreVerbHasAResult(t *testing.T) {
	statements := map[string][]string{
		"use": {"use app"}, "show databases": {"show databases"}, "show buckets": {"show buckets in app"}, "status": {"status"},
		"describe bucket": {"describe bucket Alpha in app"}, "create bucket": {"create bucket Zed in app { Name string }"},
		"create database": {"create database zz", "create database zb { replication_factor: 1, durability: buffered }"},
		"drop bucket":     {"drop bucket Beta in app"},
		"alter database":  {"alter database app { replication_factor: 2 }", "alter database app { durability: durable }"},
		"alter bucket":    {"alter bucket Gamma in app { add Age int }", "alter bucket Gamma in app { set expire at Until }"},
		"insert":          {`db.Alpha.insert({_id_: "new", Name: "n"})`, `db.Alpha.insert({Name: "n"})`},
		"get":             {`db.Alpha["k"].get()`},
		"list":            {"db.Alpha.list()", `db.Alpha.list({filter: {Name: "none"}})`},
		"count":           {"db.Alpha.count()"},
		"update":          {`db.Alpha.update({_id_: "k", $set: {Name: "m"}})`},
		"delete":          {`db.Alpha.delete({_id_: "k"})`},
	}
	for verb, row := range coreVerbs {
		if !row {
			continue
		}
		forms, ok := statements[verb]
		if !ok {
			t.Errorf("core verb %q has no statement in this test: add its result before making it core", verb)
			continue
		}
		for _, statement := range forms {
			session, fake, ctx := resultFixture(t)
			fake.node = ring.NodeDescription{NodeID: "n", MemberState: "active"}
			session.jsonMode = true
			// The document verbs need a selected database and one stored document, key "k".
			for _, setup := range []string{"use app", `db.Alpha.insert({_id_: "k", Name: "n"})`} {
				if _, err := session.Execute(ctx, setup); err != nil {
					t.Fatalf("%s: %v", setup, err)
				}
			}
			output, err := session.Execute(ctx, statement)
			if err != nil {
				t.Errorf("%s: %v", statement, err)
			} else if len(output.Result) == 0 {
				t.Errorf("%s: core verb %q has no (or an empty) Result", statement, verb)
			}
		}
	}
	for _, verb := range []string{"alter database", "alter bucket"} {
		if !coreVerbs[verb] {
			t.Errorf("%s is not core", verb)
		}
	}
}

// TestJSONResultDescribeBucketExpiryStoresOnly: no expire field means no `field` key (mutant: always emit it).
func TestJSONResultDescribeBucketExpiryStoresOnly(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	info := &fake.buckets["app.Alpha"].info
	info.ExpireStores = []ring.ExpireStoreInfo{{Field: "Events", Path: "at"}}
	result, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	want := map[string]any{"stores": []any{map[string]any{"field": "Events", "path": "at"}}, "pending": float64(0), "pending_more": false}
	if !reflect.DeepEqual(result["expires"], want) {
		t.Fatalf("expires %v, want %v", result["expires"], want)
	}
}

// TestJSONResultAlterDatabaseOmitsCopiesWhenNoneCounted: CopiesTotal 0 leaves both copies keys out.
func TestJSONResultAlterDatabaseOmitsCopiesWhenNoneCounted(t *testing.T) {
	session, _, ctx := resultFixture(t)
	result, _ := ddlResultOn(t, session, ctx, "alter database app { replication_factor: 1 }")
	wantKeys(t, "alter database no copies", result, "database", "replication_factor", "was_replication_factor", "changed")
	if result["changed"] != false {
		t.Fatalf("changed %v, want false", result["changed"])
	}
}

// TestJSONResultAggregateWithoutFieldOrBy: an aggregate with no field (a count) has neither key.
func TestJSONResultAggregateWithoutFieldOrBy(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	info := &fake.buckets["app.Alpha"].info
	info.Fields = append(info.Fields, ring.FieldInfo{ID: 2, Name: "Orders", Type: "fifoStore"})
	info.Aggregates = []ring.AggregateInfo{{Store: "Orders", Kind: "count", State: "ready"}}
	result, _ := ddlResultOn(t, session, ctx, "describe bucket Alpha in app")
	got := result["fields"].([]any)[1].(map[string]any)["aggregates"]
	if want := []any{map[string]any{"kind": "count", "state": "ready"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregates %v, want %v", got, want)
	}
}

// TestJSONResultAlterBucketExpiryOnlyIsChanged: an alter that only sets or drops the expiry changed the bucket.
func TestJSONResultAlterBucketExpiryOnlyIsChanged(t *testing.T) {
	session, _, ctx := resultFixture(t)
	set, _ := ddlResultOn(t, session, ctx, "alter bucket Alpha in app { set expire at Until }")
	if set["changed"] != true || !reflect.DeepEqual(set["added"], []any{}) || !reflect.DeepEqual(set["dropped"], []any{}) {
		t.Fatalf("set expire result %v", set)
	}
	if expires, _ := set["expires"].(map[string]any); expires["field"] != "Until" {
		t.Fatalf("expires %v, want field Until", set["expires"])
	}
	dropped, _ := ddlResultOn(t, session, ctx, "alter bucket Alpha in app { drop expire at }")
	if dropped["changed"] != true {
		t.Fatalf("drop expire changed %v, want true", dropped["changed"])
	}
	if _, present := dropped["expires"]; present {
		t.Fatalf("expires present after drop: %v", dropped)
	}
}

// bareReplyFake answers bucket calls with a reply that names neither database nor bucket.
type bareReplyFake struct{ *u52Fake }

func (f bareReplyFake) bare(info ring.BucketInfo, err error) (ring.BucketInfo, error) {
	info.Database, info.Name = "", ""
	return info, err
}

func (f bareReplyFake) CreateBucketExpiring(ctx context.Context, database, name, expire string, fields []ring.FieldDecl) (ring.BucketInfo, error) {
	return f.bare(f.u52Fake.CreateBucketExpiring(ctx, database, name, expire, fields))
}

func (f bareReplyFake) DescribeBucket(ctx context.Context, database, name string) (ring.BucketInfo, error) {
	return f.bare(f.u52Fake.DescribeBucket(ctx, database, name))
}

func (f bareReplyFake) AlterBucket(ctx context.Context, database, name string, change ring.AlterChange) (ring.BucketInfo, error) {
	return f.bare(f.u52Fake.AlterBucket(ctx, database, name, change))
}

// TestJSONResultBucketNameBackfilled: a reply with no location still gives a result that names its bucket.
func TestJSONResultBucketNameBackfilled(t *testing.T) {
	session, _, ctx := resultFixture(t)
	bare := NewRingSession(bareReplyFake{session.api.(*u52Fake)})
	for _, statement := range []string{"create bucket New in app { Name string }", "describe bucket Alpha in app", "alter bucket Beta in app { add Age int }"} {
		result, _ := ddlResultOn(t, bare, ctx, statement)
		if result["database"] != "app" || result["bucket"] == "" || result["bucket"] == nil {
			t.Errorf("%s: result %v does not name its bucket", statement, result)
		}
	}
}

// TestJSONResultDurabilityWord: durable when the server sends none, the server's word otherwise.
func TestJSONResultDurabilityWord(t *testing.T) {
	if databaseDurability("") != "durable" || databaseDurability("buffered") != "buffered" {
		t.Fatalf("durability words %q %q", databaseDurability(""), databaseDurability("buffered"))
	}
	durable, _ := ddlResult(t, "create database d1")
	buffered, _ := ddlResult(t, "create database d2 { replication_factor: 1, durability: buffered }")
	if durable["durability"] != "durable" || buffered["durability"] != "buffered" {
		t.Fatalf("durable %v buffered %v", durable["durability"], buffered["durability"])
	}
}

// noStorageFake answers create database with no storage word, as a server that omits it would.
type noStorageFake struct{ *u52Fake }

func (f noStorageFake) CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error) {
	info, err := f.u52Fake.CreateDatabaseWithStorage(ctx, name, rf, storage)
	info.Storage = ""
	return info, err
}

// TestJSONResultCreateDatabaseOmitsUnsentStorage: an empty storage word is an absent key, not "".
func TestJSONResultCreateDatabaseOmitsUnsentStorage(t *testing.T) {
	session := NewRingSession(noStorageFake{newU52Fake()})
	result, _ := ddlResultOn(t, session, context.Background(), "create database shop")
	wantKeys(t, "create database", result, "database", "id", "replication_factor", "durability")
}

func ddlResultOn(t *testing.T, session *RingSession, ctx context.Context, statement string) (map[string]any, RingOutput) {
	t.Helper()
	output, err := session.Execute(ctx, statement)
	if err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return roundTrip(t, output.Result), output
}
