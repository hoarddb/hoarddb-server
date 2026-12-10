package wire

import (
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// memberNames lists the top-level member names of a BSON document in wire order.
func memberNames(t *testing.T, raw []byte) []string {
	t.Helper()
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(doc))
	for _, member := range doc {
		names = append(names, member.Key)
	}
	return names
}

// TestCreateDatabaseDurabilityOnTheAdminWire is T7c: checkRingAdmin accepts durability on
// create_database and alter_database (T7b) and no other command; the describe and create
// replies carry it after storage only when buffered; a request that names none is the document
// every earlier build sent; and a server creates and describes a buffered database.
// Against: durability accepted as a stray member, a reply that writes it for a durable database,
// a decoder that drops it.
func TestCreateDatabaseDurabilityOnTheAdminWire(t *testing.T) {
	asked, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "log", Durability: "buffered"})
	if err != nil {
		t.Fatalf("a buffered create is refused: %v", err)
	}
	if names := strings.Join(memberNames(t, asked), " "); names != "cmd name durability" {
		t.Fatalf("a buffered create carries members %q, want \"cmd name durability\"", names)
	}
	decoded, err := DecodeRingAdmin(asked)
	if err != nil || decoded.Durability != "buffered" {
		t.Fatalf("decoded request %+v, %v", decoded, err)
	}
	plain, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "log"})
	if err != nil {
		t.Fatal(err)
	}
	if names := strings.Join(memberNames(t, plain), " "); names != "cmd name" {
		t.Fatalf("a create that names no durability carries members %q, want \"cmd name\"", names)
	}
	_, err = EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "log", Durability: "lazy"})
	if err == nil || !strings.Contains(err.Error(), `create_database: durability is "lazy" and a durability is durable or buffered. Leave durability out for durable.`) {
		t.Errorf("an unknown durability word: err = %v", err)
	}

	for _, req := range []RingAdminRequest{
		{Cmd: AdminCreateBucket, Database: "app", Name: "User", Fields: []RingAdminField{}},
		{Cmd: AdminDescribeDatabase, Database: "app"},
		{Cmd: AdminShowDatabases},
		{Cmd: AdminShowBuckets, Database: "app"},
		{Cmd: AdminDropBucket, Database: "app", Bucket: "User"},
	} {
		req.Durability = "buffered"
		if _, err := EncodeRingAdmin(req); err == nil || !strings.Contains(err.Error(), "durability") {
			t.Errorf("%s with durability: err = %v, want a refusal that names durability", req.Cmd, err)
		}
	}
	described, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeDatabase, Name: "log", DatabaseID: 1, RF: 1, Buckets: []RingAdminListed{}, Storage: AdminStorageDisk, Durability: "buffered"})
	if err != nil {
		t.Fatalf("a buffered describe reply is refused: %v", err)
	}
	names := memberNames(t, described)
	storageAt, durabilityAt := -1, -1
	for i, name := range names {
		switch name {
		case "storage":
			storageAt = i
		case "durability":
			durabilityAt = i
		}
	}
	if durabilityAt != storageAt+1 || storageAt < 0 {
		t.Errorf("describe reply members %v: durability must follow storage", names)
	}
	back, err := DecodeRingAdminReply(described)
	if err != nil || back.Durability != "buffered" {
		t.Fatalf("describe reply round trip %+v, %v", back, err)
	}
	durable, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeDatabase, Name: "log", DatabaseID: 1, RF: 1, Buckets: []RingAdminListed{}, Storage: AdminStorageDisk})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(memberNames(t, durable), "durability") {
		t.Error("a durable describe reply carries durability")
	}
	created, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminCreateDatabase, DatabaseID: 3, RF: 1, Storage: AdminStorageDisk, Durability: "buffered"})
	if err != nil {
		t.Fatalf("a buffered create reply is refused: %v", err)
	}
	if got, err := DecodeRingAdminReply(created); err != nil || got.Durability != "buffered" {
		t.Fatalf("create reply round trip %+v, %v", got, err)
	}
	for _, reply := range []RingAdminReply{
		{Cmd: AdminShowDatabases, Databases: []RingAdminDatabase{}, Durability: "buffered"},
		{Cmd: AdminShowBuckets, Buckets: []RingAdminListed{}, Durability: "buffered"},
	} {
		if _, err := EncodeRingAdminReply(reply); err == nil {
			t.Errorf("a %s reply with durability was accepted", reply.Cmd)
		}
	}

	env := u66Start(t)
	c := env.login(t)
	made := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "log", Durability: "buffered"}))
	if made.Durability != "buffered" {
		t.Fatalf("a buffered create answers %+v", made)
	}
	if row, _ := env.node.topology.Database(uint64(made.DatabaseID)); !row.Buffered {
		t.Error("the topology does not mark the database buffered")
	}
	if shown := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminDescribeDatabase, Database: "log"})); shown.Durability != "buffered" {
		t.Errorf("describe of a buffered database answers %+v", shown)
	}
	u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "plain"}))
	if shown := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminDescribeDatabase, Database: "plain"})); shown.Durability != "" {
		t.Errorf("describe of a durable database answers durability %q", shown.Durability)
	}
	two := int32(2)
	refusal := u66Refusal(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "log2", RF: &two, Durability: "buffered"}), cluster.CodeInvalidArgument)
	if !strings.HasPrefix(refusal.Message, `Database "log2": durability: buffered keeps one copy in this release`) {
		t.Errorf("buffered with two copies: %q", refusal.Message)
	}
}
