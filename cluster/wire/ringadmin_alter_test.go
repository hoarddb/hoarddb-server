package wire

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

func alterRequests() []RingAdminRequest {
	return []RingAdminRequest{
		{Cmd: AdminAlterDatabase, Database: "app", RF: u75Int32(2)},
		{Cmd: AdminAlterDatabase, Database: "app", RF: u75Int32(3)},
	}
}

func alterReplies() []RingAdminReply {
	return []RingAdminReply{
		{Cmd: AdminAlterDatabase, DatabaseID: 1, RF: 2, WasRF: 1, CopiesReady: 8192, CopiesTotal: 16384},
		{Cmd: AdminAlterDatabase, DatabaseID: 4, RF: 2, WasRF: 2, CopiesReady: 16384, CopiesTotal: 16384},
		{Cmd: AdminAlterDatabase, DatabaseID: 4, RF: 3, WasRF: 2, CopiesReady: 0, CopiesTotal: 24576},
	}
}

// TestAlterDatabaseCommandRoundTrips: every request and reply shape is encoded and decoded to
// the same value.
func TestAlterDatabaseCommandRoundTrips(t *testing.T) {
	for _, req := range alterRequests() {
		raw, err := EncodeRingAdmin(req)
		if err != nil {
			t.Fatalf("encode %+v: %v", req, err)
		}
		got, err := DecodeRingAdmin(raw)
		if err != nil || got.Cmd != req.Cmd || got.Database != req.Database || got.RF == nil || *got.RF != *req.RF {
			t.Fatalf("round trip of %+v gave %+v, %v", req, got, err)
		}
	}
	for _, reply := range alterReplies() {
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatalf("encode %+v: %v", reply, err)
		}
		got, err := DecodeRingAdminReply(raw)
		if err != nil || !reflect.DeepEqual(got, reply) {
			t.Fatalf("round trip of %+v gave %+v, %v", reply, got, err)
		}
	}
}

// TestAlterDatabaseCodecRefusesAnExtraMember: the decoder takes the canonical document and
// nothing else. [BREAK: drop the re-encode comparison in DecodeRingAdmin]
func TestAlterDatabaseCodecRefusesAnExtraMember(t *testing.T) {
	doc := func(elements ...bson.E) []byte {
		raw, err := bson.Marshal(bson.D(elements))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	cmd, database, rf := bson.E{Key: "cmd", Value: AdminAlterDatabase}, bson.E{Key: "database", Value: "app"}, bson.E{Key: "rf", Value: int32(2)}
	if _, err := DecodeRingAdmin(doc(cmd, database, rf)); err != nil {
		t.Fatalf("the canonical request is refused: %v", err)
	}
	for name, raw := range map[string][]byte{
		"extra member":   doc(cmd, database, rf, bson.E{Key: "extra", Value: int32(1)}),
		"reordered":      doc(cmd, rf, database),
		"rf as int64":    doc(cmd, database, bson.E{Key: "rf", Value: int64(2)}),
		"rf twice":       doc(cmd, database, rf, rf),
		"storage":        doc(cmd, database, rf, bson.E{Key: "storage", Value: "memory"}),
		"rf missing":     doc(cmd, database),
		"database empty": doc(cmd, bson.E{Key: "database", Value: ""}, rf),
		"rf zero":        doc(cmd, database, bson.E{Key: "rf", Value: int32(0)}),
	} {
		if _, err := DecodeRingAdmin(raw); err == nil {
			t.Errorf("request %s: accepted", name)
		}
	}
	reply := func(elements ...bson.E) []byte { return doc(elements...) }
	good := []bson.E{{Key: "cmd", Value: AdminAlterDatabase}, {Key: "database_id", Value: int64(1)}, {Key: "rf", Value: int32(2)},
		{Key: "was_rf", Value: int32(1)}, {Key: "copies_ready", Value: int32(8192)}, {Key: "copies_total", Value: int32(16384)}}
	if _, err := DecodeRingAdminReply(reply(good...)); err != nil {
		t.Fatalf("the canonical reply is refused: %v", err)
	}
	mutate := func(at int, value any) []byte {
		changed := append([]bson.E(nil), good...)
		changed[at].Value = value
		return reply(changed...)
	}
	for name, raw := range map[string][]byte{
		"extra member":            reply(append(append([]bson.E(nil), good...), bson.E{Key: "storage", Value: "disk"})...),
		"was above rf":            mutate(3, int32(3)),
		"was below one":           mutate(3, int32(0)),
		"ready above total":       mutate(4, int32(16385)),
		"ready negative":          mutate(4, int32(-1)),
		"total zero":              mutate(5, int32(0)),
		"database_id as int32":    mutate(1, int32(1)),
		"copies_total as int64":   mutate(5, int64(16384)),
		"reordered was and ready": reply(good[0], good[1], good[2], good[4], good[3], good[5]),
	} {
		if _, err := DecodeRingAdminReply(raw); err == nil {
			t.Errorf("reply %s: accepted", name)
		}
	}
}

// TestAlterDatabaseRequestRefusalsNameTheFix covers the request checks that name the member.
func TestAlterDatabaseRequestRefusalsNameTheFix(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  RingAdminRequest
		want []string
	}{
		{"no rf", RingAdminRequest{Cmd: AdminAlterDatabase, Database: "app"}, []string{"alter_database", "rf", "send"}},
		{"rf zero", RingAdminRequest{Cmd: AdminAlterDatabase, Database: "app", RF: u75Int32(0)}, []string{"alter_database", "rf", "1 or more"}},
		{"no database", RingAdminRequest{Cmd: AdminAlterDatabase, RF: u75Int32(2)}, []string{"alter_database", "database"}},
		{"with a name", RingAdminRequest{Cmd: AdminAlterDatabase, Database: "app", Name: "x", RF: u75Int32(2)}, []string{"alter_database", "name", "Remove"}},
		{"with storage", RingAdminRequest{Cmd: AdminAlterDatabase, Database: "app", RF: u75Int32(2), Storage: "memory"}, []string{"alter_database", "storage", "Remove"}},
	} {
		_, err := EncodeRingAdmin(tc.req)
		var coded *cluster.Error
		if err == nil || !u75Coded(err, &coded) || coded.Code != cluster.CodeInvalidArgument {
			t.Errorf("%s: encoded or wrong error: %v", tc.name, err)
			continue
		}
		for _, word := range tc.want {
			if !strings.Contains(coded.Message, word) {
				t.Errorf("%s: the refusal %q does not mention %q", tc.name, coded.Message, word)
			}
		}
	}
}

// TestAlterDatabaseClassIsARingClass: the class is 0x9F and is listed with the others.
func TestAlterDatabaseClassIsARingClass(t *testing.T) {
	listed := false
	for _, class := range RingClasses() {
		listed = listed || class == RingClassAlterDatabase
	}
	if RingClassAlterDatabase != 0x9F || !listed {
		t.Fatalf("class 0x%02x listed=%v, want 0x9F and listed", RingClassAlterDatabase, listed)
	}
}

// TestDescribeDatabaseReplyCarriesTheCopyProgress: copies_ready and copies_total are optional
// reply members of describe_database, and a ready above the total is refused.
func TestDescribeDatabaseReplyCarriesTheCopyProgress(t *testing.T) {
	reply := RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 2, Storage: AdminStorageDisk,
		Buckets: []RingAdminListed{}, CopiesReady: 812, CopiesTotal: 16384}
	raw, err := EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRingAdminReply(raw)
	if err != nil || got.CopiesReady != 812 || got.CopiesTotal != 16384 {
		t.Fatalf("round trip gave %+v, %v", got, err)
	}
	reply.CopiesReady = 16385
	if _, err := EncodeRingAdminReply(reply); err == nil {
		t.Error("a describe_database reply with ready above total was encoded")
	}
	plain := RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 1, Storage: AdminStorageDisk, Buckets: []RingAdminListed{}}
	plainRaw, err := EncodeRingAdminReply(plain)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(plainRaw, []byte("copies_total")) {
		t.Error("a describe_database reply with no progress wrote copies_total")
	}
}

// TestOnlyAlterAndDescribeRepliesCarryCopies: any other command's reply with a copies member is refused.
func TestOnlyAlterAndDescribeRepliesCarryCopies(t *testing.T) {
	reply := RingAdminReply{Cmd: AdminCreateDatabase, DatabaseID: 1, RF: 1, Storage: AdminStorageDisk, CopiesTotal: 5}
	if _, err := EncodeRingAdminReply(reply); err == nil {
		t.Error("a create_database reply with copies_total was encoded")
	}
}

// TestAlterDatabaseServeAsksTheClusterManagerClassAlone: the one ask is class-only (a raise is not
// scoped to a database), a refusal names the role, and no ask for a database is made.
// [BREAK: ask Authorize with the database named]
func TestAlterDatabaseServeAsksTheClusterManagerClassAlone(t *testing.T) {
	node, _ := u63Fresh(t)
	gate := &t6Gate{deny: true}
	denied := u66Refusal(t, t6Serve(t, node, gate, RingAdminRequest{Cmd: AdminAlterDatabase, Database: u30iDB, RF: u75Int32(2)}), cluster.CodePermissionDenied)
	if !strings.Contains(denied.Message, "cluster-manager@*") || !strings.Contains(denied.Message, "Nothing was done") {
		t.Errorf("the denial %q does not name the role and say nothing was done", denied.Message)
	}
	if len(gate.asked) != 1 || gate.asked[0] != (RingAccess{Class: RingClassAlterDatabase}) {
		t.Fatalf("asked %+v, want one class-only ask", gate.asked)
	}
}

// TestAlterDatabaseServeRefusesWhatTheNodeRefuses: a single-voter cluster cannot hold a second
// copy, and the wire answers RF_UNSUPPORTED with the detail the create answers with.
func TestAlterDatabaseServeRefusesWhatTheNodeRefuses(t *testing.T) {
	node, _ := u63Fresh(t)
	refusal := u66Refusal(t, t6Serve(t, node, &t6Gate{}, RingAdminRequest{Cmd: AdminAlterDatabase, Database: u30iDB, RF: u75Int32(2)}), cluster.CodeRFUnsupported)
	if !strings.Contains(refusal.Message, "Nothing was changed") || !strings.Contains(refusal.Message, "voters") {
		t.Errorf("the refusal %q does not say what was refused", refusal.Message)
	}
	missing := u66Refusal(t, t6Serve(t, node, &t6Gate{}, RingAdminRequest{Cmd: AdminAlterDatabase, Database: "nope", RF: u75Int32(2)}), cluster.CodeNotFound)
	if !strings.Contains(missing.Message, "show databases") {
		t.Errorf("the refusal %q does not name show databases", missing.Message)
	}
	same := u75Reply(t, t6Serve(t, node, &t6Gate{}, RingAdminRequest{Cmd: AdminAlterDatabase, Database: u30iDB, RF: u75Int32(1)}))
	if same.Cmd != AdminAlterDatabase || same.RF != 1 || same.WasRF != 1 || same.DatabaseID < 1 {
		t.Fatalf("a raise to the factor in force answered %+v, want rf 1 and was_rf 1", same)
	}
}

// TestDescribeDatabaseCountsCopiesFromTheCommittedBits: the progress of a database is the copies
// of its committed factor that hold their committed bit, and nothing for a database the state does
// not hold. A node with no cluster has no bits to count, so describe_database leaves the pair out.
// [BREAK: count the copy set at RF 1]
func TestDescribeDatabaseCountsCopiesFromTheCommittedBits(t *testing.T) {
	st := alterFixtureBits(t, 2, func(member string) []byte {
		bits := bytes.Repeat([]byte{0xFF}, 1024)
		if member == "n3" {
			clear(bits[:128]) // 1024 slots of n3 are not ready
		}
		return bits
	})
	ready, total := describeProgress(st, int64(reconDB), nil)
	table := cluster.BuildTable(st)
	missing := 0
	for slot := range uint16(1024) {
		for _, member := range table.Copies(slot, 2) {
			if member.ID == "n3" {
				missing++
			}
		}
	}
	if total != 2*8192 || int(total-ready) != missing || missing == 0 {
		t.Fatalf("describeProgress = %d of %d, want %d copies not ready of %d", ready, total, missing, 2*8192)
	}
	if ready, total := describeProgress(st, 99, nil); ready != 0 || total != 0 {
		t.Fatalf("an unknown database answered %d of %d", ready, total)
	}
	node, _ := u63Fresh(t)
	reply := u75Reply(t, t6Serve(t, node, &t6Gate{}, RingAdminRequest{Cmd: AdminDescribeDatabase, Database: u30iDB}))
	if reply.CopiesTotal != 0 || reply.CopiesReady != 0 {
		t.Fatalf("a node with no cluster answered %d of %d copies, want no progress", reply.CopiesReady, reply.CopiesTotal)
	}
}

// TestDescribeProgressShowsAFreshOneCopyDatabaseReady is BUG-1090 at the wire: describe database on a
// one-copy database no member has reported yet answers every copy ready, not "copying". [BREAK: read
// cluster.CopiesReadyOn in describeProgress]
func TestDescribeProgressShowsAFreshOneCopyDatabaseReady(t *testing.T) {
	st := alterFixture(t, 1)
	st.SeedBitmaps = nil
	ready, total := describeProgress(st, int64(reconDB), nil)
	if total != 8192 || ready != total {
		t.Fatalf("describeProgress on a fresh one-copy database = %d of %d, want 8192 of 8192", ready, total)
	}
}

// TestDescribeProgressOnACachedTableDoesNotRankTheSlotsAgain: with the topology's table the count
// reads bits only, so any reader that asks does not allocate per slot. [BREAK: ignore the table
// and call BuildTable]
func TestDescribeProgressOnACachedTableDoesNotRankTheSlotsAgain(t *testing.T) {
	st := alterFixture(t, 2)
	table := cluster.BuildTable(st)
	wantReady, wantTotal := describeProgress(st, int64(reconDB), nil)
	if r, tot := describeProgress(st, int64(reconDB), table); r != wantReady || tot != wantTotal {
		t.Fatalf("with a table %d of %d, without %d of %d", r, tot, wantReady, wantTotal)
	}
	cached := testing.AllocsPerRun(5, func() { describeProgress(st, int64(reconDB), table) })
	ranked := testing.AllocsPerRun(5, func() { describeProgress(st, int64(reconDB), nil) })
	t.Logf("allocations per call: %.0f with the cached table, %.0f ranking it", cached, ranked)
	if cached > 50 {
		t.Fatalf("%.0f allocations per call with the table: the count still allocates per slot", cached)
	}
}
