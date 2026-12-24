package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// storageElement reports whether the BSON document holds a top-level storage member and its value.
func storageElement(t *testing.T, raw []byte) (string, bool) {
	t.Helper()
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	value, ok := doc["storage"]
	if !ok {
		return "", false
	}
	word, isString := value.(string)
	if !isString {
		t.Fatalf("storage is %T, want string", value)
	}
	return word, true
}

// TestCreateDatabaseOverTheWireCarriesStorageBothWays: [GUARD decode storage in the request and
// drop it in the reply, or the reverse].
func TestCreateDatabaseOverTheWireCarriesStorageBothWays(t *testing.T) {
	asked, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "scratch", Storage: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	if word, ok := storageElement(t, asked); !ok || word != "memory" {
		t.Fatalf("request storage member = %q, %v; want \"memory\"", word, ok)
	}
	decoded, err := DecodeRingAdmin(asked)
	if err != nil || decoded.Storage != "memory" {
		t.Fatalf("decoded request %+v, %v", decoded, err)
	}
	plain, err := EncodeRingAdmin(RingAdminRequest{Cmd: AdminCreateDatabase, Name: "plain"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := storageElement(t, plain); ok {
		t.Error("a create that names no storage still carries a storage member")
	}

	answered, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminCreateDatabase, DatabaseID: 3, RF: 1, Storage: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	if word, ok := storageElement(t, answered); !ok || word != "memory" {
		t.Fatalf("reply storage member = %q, %v; want \"memory\"", word, ok)
	}
	back, err := DecodeRingAdminReply(answered)
	if err != nil || back.Storage != "memory" {
		t.Fatalf("decoded reply %+v, %v", back, err)
	}

	env := u66Start(t)
	c := env.login(t)
	created := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "scratch", Storage: "memory"}))
	if created.Storage != "memory" {
		t.Fatalf("a memory create answered storage %q, want memory", created.Storage)
	}
	if id, ok := env.node.topology.DatabaseID("scratch"); !ok || !env.node.topology.MemoryDatabase(id) {
		t.Error("the created database is not a memory database in the committed state")
	}
}

// TestCreateMemoryDatabaseIsAccepted: a create with storage memory commits one copy, and a second
// copy is refused with the memory sentence and commits nothing. [GUARD the three refusals this
// replaces: the wire, the cli and ringclient each refused memory before the store existed].
func TestCreateMemoryDatabaseIsAccepted(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	one, two := int32(1), int32(2)
	for _, rf := range []*int32{nil, &one} {
		name := "scratch"
		if rf != nil {
			name = "scratchOne"
		}
		reply := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: name, RF: rf, Storage: "memory"}))
		if reply.Storage != "memory" || reply.RF != 1 {
			t.Errorf("create with rf %v answered %+v, want one copy in memory", rf, reply)
		}
	}
	refusal := u66Refusal(t, u75Send(t, c, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "twoCopies", RF: &two, Storage: "memory"}), cluster.CodeInvalidArgument)
	if refusal.Message != cluster.MemoryRFRefusal {
		t.Errorf("message = %q, want exactly %q", refusal.Message, cluster.MemoryRFRefusal)
	}
	if _, ok := env.node.topology.DatabaseID("twoCopies"); ok {
		t.Error("a refused create_database committed the database")
	}
}

// TestCreateDatabaseWithStorageMemoryAndTwoCopiesIsRefusedBeforeTheAdminLock: the early refusal names the
// fix before the create takes the admin lock or reads the node: the server here has no node, and any
// step past the refusal would block on the held lock or fail on the nil node.
func TestCreateDatabaseWithStorageMemoryAndTwoCopiesIsRefusedBeforeTheAdminLock(t *testing.T) {
	server := &ringServer{}
	server.adminMu.Lock()
	defer server.adminMu.Unlock()
	two := int32(2)
	done := make(chan error, 1)
	go func() {
		_, err := server.createDatabase(context.Background(), RingAdminRequest{Cmd: AdminCreateDatabase, Name: "scratch", RF: &two, Storage: AdminStorageMemory})
		done <- err
	}()
	select {
	case err := <-done:
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument || coded.Message != cluster.MemoryRFRefusal {
			t.Fatalf("refusal = %v, want INVALID_ARGUMENT with exactly %q", err, cluster.MemoryRFRefusal)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a two-copy memory create waited for the admin lock; the early refusal is gone")
	}
}

// TestTheReplyStorageRefusalsNameTheFix: a rule 3 text names the thing and the fix.
func TestTheReplyStorageRefusalsNameTheFix(t *testing.T) {
	_, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 1, Buckets: []RingAdminListed{}, Storage: "ram"})
	const unknownWord = `a reply names storage "ram", and a database is on "disk" or in "memory" only: this server and client are different builds, so run the same build on both (upgrade the older one)`
	if err == nil || err.Error() != unknownWord {
		t.Errorf("an unknown storage word: err = %v, want exactly %q", err, unknownWord)
	}
	_, err = EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 1, Buckets: []RingAdminListed{}, Storage: "disk", MemoryBytes: 5})
	const figures = "a describe_database reply carries memory_bytes and memory_cap_bytes only for a memory database, never a negative figure, and this one is disk with 5 and 0: send both as 0 for a disk database"
	if err == nil || err.Error() != figures {
		t.Errorf("memory figures on a disk database: err = %v, want exactly %q", err, figures)
	}
}

// TestACreateReplyIsTheCommittedRowOrARefusal: the create reply carries what the committed state
// holds for the name. A row with other copies or storage than the request is refused with the fix,
// never answered with the requested options.
// [BREAK: build the reply from the request again]
func TestACreateReplyIsTheCommittedRowOrARefusal(t *testing.T) {
	state := cluster.ClusterState{Databases: []cluster.Database{
		{Name: "app", ID: 4, RF: 1, Storage: cluster.StorageDisk},
		{Name: "cache", ID: 5, RF: 1, Storage: cluster.StorageMemory},
	}}
	two := int32(2)
	cases := []struct {
		name string
		req  RingAdminRequest
		rf   int32
	}{
		{"other storage", RingAdminRequest{Cmd: AdminCreateDatabase, Name: "app", Storage: AdminStorageMemory}, 1},
		{"other copies", RingAdminRequest{Cmd: AdminCreateDatabase, Name: "app", RF: &two}, 2},
		{"disk asked of a memory row", RingAdminRequest{Cmd: AdminCreateDatabase, Name: "cache"}, 1},
	}
	for _, c := range cases {
		reply, err := committedCreateReply(state, c.req, 4, c.rf)
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != cluster.CodeConflict {
			t.Errorf("%s: reply %+v, err %v; want a CONFLICT refusal", c.name, reply, err)
		}
	}
	reply, err := committedCreateReply(state, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "cache", Storage: AdminStorageMemory}, 5, 1)
	if err != nil || reply.DatabaseID != 5 || reply.RF != 1 || reply.Storage != "memory" {
		t.Errorf("a create that matches its row: reply %+v, err %v", reply, err)
	}
	if _, err := committedCreateReply(state, RingAdminRequest{Cmd: AdminCreateDatabase, Name: "gone"}, 9, 1); err == nil {
		t.Error("a create whose database is not in the committed state was answered")
	}
}

// TestACreateReplyDoesNotDenyACommittedCreate: a row with this create's own id was written by
// this create, so options that differ now were changed after it committed, and the text must not
// say nothing was changed. A row with another id was written by another create, and for this
// request nothing was changed.
// [BREAK: use the one text for both rows]
func TestACreateReplyDoesNotDenyACommittedCreate(t *testing.T) {
	state := cluster.ClusterState{Databases: []cluster.Database{{Name: "app", ID: 4, RF: 2, Storage: cluster.StorageDisk}}}
	req := RingAdminRequest{Cmd: AdminCreateDatabase, Name: "app"}
	_, err := committedCreateReply(state, req, 4, 1)
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeConflict {
		t.Fatalf("own id, other copies: err %v, want CONFLICT", err)
	}
	if strings.Contains(coded.Message, "Nothing was changed") || !strings.Contains(coded.Message, "was created as id 4") {
		t.Errorf("own id: %q must say the create committed and must not say nothing was changed", coded.Message)
	}
	_, err = committedCreateReply(state, req, 7, 1)
	if !errors.As(err, &coded) || !strings.Contains(coded.Message, "Nothing was changed") {
		t.Errorf("other id: %v, want the text that says nothing was changed", err)
	}
}

// TestCreateMemoryDatabaseIsRefusedUntilEveryMemberHasTheStore is the pending test of the feature-row gate.
// It is skipped, not deleted, so the gate stays visible: the day the row exists it is the first test to write.
func TestCreateMemoryDatabaseIsRefusedUntilEveryMemberHasTheStore(t *testing.T) {
	t.Skip("not built yet: the gate is a " +
		"FeatureMemoryStorage row like FeatureBufferedDurability. Once it exists, " +
		"the create refuses with the one-line text of the row while any member lacks the volatile store; the check sits in " +
		"ringServer.createDatabase next to the rf branch")
}
