package ringclient

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// refusingKeyed is a node that refuses the first refusals keyed requests with code and
// answers the rest applied, recording the request id of every send.
type refusingKeyed struct {
	mu       sync.Mutex
	ids      [][16]byte
	code     cluster.Code
	refusals int
}

func (k *refusingKeyed) sends() [][16]byte {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([][16]byte(nil), k.ids...)
}

func startRefusingServer(t *testing.T, code cluster.Code, refusals int) (*Client, *refusingKeyed) {
	t.Helper()
	var decl, schema atomic.Int64
	describe := describeHandler(t, &decl, &schema)
	keyed := &refusingKeyed{code: code, refusals: refusals}
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		if frame.Opcode != transport.OpRingKeyed {
			describe(conn, frame)
			return
		}
		keyed.mu.Lock()
		keyed.ids = append(keyed.ids, frame.RequestID)
		refuse := len(keyed.ids) <= keyed.refusals
		keyed.mu.Unlock()
		if refuse {
			conn.refuse(frame, keyed.code, "the lease round ran late; retry in a moment")
			return
		}
		found := true
		doc, err := bson.Marshal(bson.D{{Key: "Name", Value: "Ada"}})
		if err != nil {
			t.Error(err)
			return
		}
		reply, err := wire.EncodeRingReply(wire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{doc}})
		if err != nil {
			t.Error(err)
			return
		}
		conn.reply(frame, reply)
	})
	return dialFake(t, server), keyed
}

// TestARequestSafeToRepeatIsSentAgainOnNoQuorumAndLeaseLapsed, as the public Go driver does:
// NO_QUORUM and LEASE_LAPSED pass by themselves (BUG-0808, BUG-0899), so a read, and a write
// that repeats to the same effect under its request id, is sent again after a backoff, under
// the same id, until the caller's deadline, and the caller sees the answer of the last send.
// [BREAK: return a NO_QUORUM or LEASE_LAPSED refusal from keyed at once]
func TestARequestSafeToRepeatIsSentAgainOnNoQuorumAndLeaseLapsed(t *testing.T) {
	cases := []struct {
		name string
		code cluster.Code
		send func(ctx context.Context, users *Bucket) error
	}{
		{"an insert refused NO_QUORUM", cluster.CodeNoQuorum, func(ctx context.Context, users *Bucket) error {
			_, err := users.Insert(ctx, "ada", Doc{"Name": "Ada"})
			return err
		}},
		{"an insert refused LEASE_LAPSED", cluster.CodeLeaseLapsed, func(ctx context.Context, users *Bucket) error {
			_, err := users.Insert(ctx, "ada", Doc{"Name": "Ada"})
			return err
		}},
		{"an insert refused STOPPING", cluster.CodeStopping, func(ctx context.Context, users *Bucket) error {
			_, err := users.Insert(ctx, "ada", Doc{"Name": "Ada"})
			return err
		}},
		{"a get refused NO_QUORUM", cluster.CodeNoQuorum, func(ctx context.Context, users *Bucket) error {
			_, err := users.Get(ctx, "ada")
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const refusals = 3
			client, keyed := startRefusingServer(t, tc.code, refusals)
			if err := tc.send(testContext(t), client.Bucket("db", "User")); err != nil {
				t.Fatalf("refused %d times and then answered, the call failed: %v", refusals, err)
			}
			ids := keyed.sends()
			if len(ids) != refusals+1 {
				t.Fatalf("%d sends, want %d: every refusal sent again", len(ids), refusals+1)
			}
			for _, id := range ids[1:] {
				if id != ids[0] {
					t.Fatalf("a resend went out under another request id: %x", ids)
				}
			}
		})
	}
}

// TestAWriteThatAppliesAgainIsSentAgainOnceOnly: a push repeats its effect if the owner's
// dedupe window has lost the first send, so, as the driver does, it is sent again once and
// the refusal is then the caller's.
// [BREAK: treat a push as safe to repeat until the deadline]
func TestAWriteThatAppliesAgainIsSentAgainOnceOnly(t *testing.T) {
	client, keyed := startRefusingServer(t, cluster.CodeNoQuorum, 100)
	_, err := client.Bucket("db", "User").Push(testContext(t), "ada", "Purchases", bson.D{{Key: "sku", Value: "x"}})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum {
		t.Fatalf("a push refused NO_QUORUM every time returned %v, want the NO_QUORUM refusal", err)
	}
	if got := len(keyed.sends()); got != 2 {
		t.Fatalf("the push was sent %d times, want 2: once and one resend", got)
	}
}

// TestTheRetryStopsAtTheCallersDeadline: a node that keeps refusing is waited out only until
// the caller's deadline, and the caller gets the node's refusal, not a bare timeout.
// [BREAK: back off without looking at the context]
func TestTheRetryStopsAtTheCallersDeadline(t *testing.T) {
	client, keyed := startRefusingServer(t, cluster.CodeLeaseLapsed, 1_000_000)
	users := client.Bucket("db", "User")
	if _, err := users.Info(testContext(t)); err != nil {
		t.Fatal(err)
	}
	const budget = 600 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	started := time.Now()
	_, err := users.Insert(ctx, "ada", Doc{"Name": "Ada"})
	took := time.Since(started)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeLeaseLapsed {
		t.Fatalf("a call whose deadline ended while backing off returned %v, want the LEASE_LAPSED refusal", err)
	}
	if took > budget+200*time.Millisecond {
		t.Fatalf("the call took %v with a %v deadline", took, budget)
	}
	if got := len(keyed.sends()); got < 2 {
		t.Fatalf("the insert was sent %d times in %v, want it sent again", got, budget)
	}
}

// TestAnotherRefusalIsNeverSentAgain: only the two refusals that pass by themselves are
// retried; anything else fails the same way when sent again.
// [BREAK: retry every refusal]
//
// UNAVAILABLE ("unknown outcome") is among them: the retry covers NO_QUORUM and LEASE_LAPSED
// only. The public driver also backs off on UNAVAILABLE; this client leaves that resend to
// the caller, who holds the request id (recorded in BUG-0899).
func TestAnotherRefusalIsNeverSentAgain(t *testing.T) {
	for _, code := range []cluster.Code{cluster.CodeOwnerDown, cluster.CodeUnavailable} {
		t.Run(code.String(), func(t *testing.T) {
			client, keyed := startRefusingServer(t, code, 100)
			_, err := client.Bucket("db", "User").Insert(testContext(t), "ada", Doc{"Name": "Ada"})
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != code {
				t.Fatalf("got %v, want the %v refusal", err, code)
			}
			if got := len(keyed.sends()); got != 1 {
				t.Fatalf("an insert refused %v was sent %d times, want once", code, got)
			}
		})
	}
}

// refusingAdmin is a node that refuses the first refusals RING_ADMIN requests with code and
// answers the rest as the command asks, recording the command and request id of every send.
type refusingAdmin struct {
	mu       sync.Mutex
	cmds     []string
	ids      [][16]byte
	code     cluster.Code
	refusals int
}

func (a *refusingAdmin) sent() ([]string, [][16]byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.cmds...), append([][16]byte(nil), a.ids...)
}

func startRefusingAdminServer(t *testing.T, code cluster.Code, refusals int) (*Client, *refusingAdmin) {
	t.Helper()
	server, admin := startRefusingAdmin(t, code, refusals)
	return dialFake(t, server), admin
}

// startRefusingAdminForOptions is the server alone, for a test that dials with its own options.
func startRefusingAdminForOptions(t *testing.T, code cluster.Code, refusals int) *fakeServer {
	t.Helper()
	server, _ := startRefusingAdmin(t, code, refusals)
	return server
}

func startRefusingAdmin(t *testing.T, code cluster.Code, refusals int) (*fakeServer, *refusingAdmin) {
	t.Helper()
	admin := &refusingAdmin{code: code, refusals: refusals}
	server := startFakeServer(t, func(conn *fakeConn, frame *transport.Frame) {
		if frame.Opcode != transport.OpRingAdmin {
			return
		}
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		admin.mu.Lock()
		admin.cmds = append(admin.cmds, request.Cmd)
		admin.ids = append(admin.ids, frame.RequestID)
		refuse := len(admin.ids) <= admin.refusals
		admin.mu.Unlock()
		if refuse {
			conn.refuse(frame, admin.code, "the lease round ran late; retry in a moment")
			return
		}
		var reply wire.RingAdminReply
		switch request.Cmd {
		case wire.AdminCreateDatabase:
			reply = wire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 5, RF: 1, Storage: "disk"}
		case wire.AdminCreateBucket, wire.AdminDescribeBucket:
			reply = wire.RingAdminReply{Cmd: request.Cmd, BucketID: 77, State: "active", DeclVersion: 1, Fields: userFields()}
		case wire.AdminShowDatabases:
			reply = wire.RingAdminReply{Cmd: request.Cmd, Databases: []wire.RingAdminDatabase{{Name: "app", DatabaseID: 5, RF: 1}}}
		case wire.AdminShowBuckets:
			reply = wire.RingAdminReply{Cmd: request.Cmd, Buckets: []wire.RingAdminListed{{Name: "User", BucketID: 77, State: "active"}}}
		case wire.AdminDescribeDatabase:
			reply = wire.RingAdminReply{Cmd: request.Cmd, Name: request.Database, DatabaseID: 5, RF: 1, Storage: "disk", Buckets: []wire.RingAdminListed{}}
		}
		adminReplyFrame(t, conn, frame, reply)
	})
	return server, admin
}

// TestAnAdminCallIsSentAgainOnNoQuorumAndLeaseLapsed: the reads of the catalog and the two
// creates, which the server documents as safe to repeat, wait out a NO_QUORUM or LEASE_LAPSED
// under the same request id, as the keyed calls do. A dump's catalog reads and a restore's
// creates go through these calls, so one brief refusal no longer stops the verb.
// [BREAK: send adminWithID through Client.call instead of callRepeating]
func TestAnAdminCallIsSentAgainOnNoQuorumAndLeaseLapsed(t *testing.T) {
	user := []FieldDecl{{Name: "Name", Type: "string"}}
	calls := []struct {
		name string
		cmd  string
		send func(ctx context.Context, client *Client) error
	}{
		{"create database", wire.AdminCreateDatabase, func(ctx context.Context, c *Client) error { _, err := c.CreateDatabase(ctx, "app", 0); return err }},
		{"create bucket", wire.AdminCreateBucket, func(ctx context.Context, c *Client) error {
			_, err := c.CreateBucket(ctx, "app", "User", user)
			return err
		}},
		{"show databases", wire.AdminShowDatabases, func(ctx context.Context, c *Client) error { _, err := c.ShowDatabases(ctx, PageRequest{}); return err }},
		{"describe database", wire.AdminDescribeDatabase, func(ctx context.Context, c *Client) error {
			_, err := c.DescribeDatabase(ctx, "app", PageRequest{Limit: 1})
			return err
		}},
		{"show buckets", wire.AdminShowBuckets, func(ctx context.Context, c *Client) error {
			_, err := c.ShowBuckets(ctx, "app", PageRequest{})
			return err
		}},
		{"describe bucket", wire.AdminDescribeBucket, func(ctx context.Context, c *Client) error { _, err := c.DescribeBucket(ctx, "app", "User"); return err }},
	}
	for _, code := range []cluster.Code{cluster.CodeNoQuorum, cluster.CodeLeaseLapsed} {
		for _, tc := range calls {
			t.Run(tc.name+" refused "+code.String(), func(t *testing.T) {
				const refusals = 2
				client, admin := startRefusingAdminServer(t, code, refusals)
				if err := tc.send(testContext(t), client); err != nil {
					t.Fatalf("refused %d times and then answered, the call failed: %v", refusals, err)
				}
				cmds, ids := admin.sent()
				if len(ids) != refusals+1 {
					t.Fatalf("%d sends of %v, want %d: every refusal sent again", len(ids), cmds, refusals+1)
				}
				for _, id := range ids[1:] {
					if id != ids[0] {
						t.Fatalf("a resend went out under another request id: %x", ids)
					}
				}
			})
		}
	}
}

// TestAnAdminChangeIsNotSentAgainOnItsOwn: an alter or a drop is not on the repeat list until
// its idempotence is stated, and the membership verbs change who the cluster is, so the first
// refusal is the caller's and exactly one request goes out.
// [BREAK: add alter_bucket or drop_bucket to adminRepeats]
func TestAnAdminChangeIsNotSentAgainOnItsOwn(t *testing.T) {
	calls := []struct {
		name string
		send func(ctx context.Context, client *Client) error
	}{
		{"alter bucket", func(ctx context.Context, c *Client) error {
			_, err := c.AlterBucket(ctx, "app", "User", AlterChange{Drop: []string{"Name"}})
			return err
		}},
		{"drop bucket", func(ctx context.Context, c *Client) error { return c.DropBucket(ctx, "app", "User", "User") }},
		{"alter database", func(ctx context.Context, c *Client) error {
			_, err := c.AlterDatabase(ctx, "app", 2)
			return err
		}},
		{"join", func(ctx context.Context, c *Client) error {
			_, err := c.Join(ctx, "node-d", "node-d.internal:7001", "key", false)
			return err
		}},
		{"replace node", func(ctx context.Context, c *Client) error {
			_, err := c.ReplaceNode(ctx, "node-b", "node-b.internal:7001", "key", false)
			return err
		}},
		{"seeding retry", func(ctx context.Context, c *Client) error { return c.SeedingRetry(ctx, "app", 3) }},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			client, admin := startRefusingAdminServer(t, cluster.CodeNoQuorum, 100)
			err := tc.send(testContext(t), client)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum {
				t.Fatalf("returned %v, want the NO_QUORUM refusal", err)
			}
			if cmds, _ := admin.sent(); len(cmds) != 1 {
				t.Fatalf("sent %v, want one send", cmds)
			}
		})
	}
}

// TestEveryAdminVerbHasARepeatClass names the class of each RING_ADMIN verb and enumerates the
// verbs from wire.AdminCommands (which a wire test keeps equal to the Admin* constants), so a
// verb added to the wire without a decision here fails this test instead of being sent once
// by accident.
func TestEveryAdminVerbHasARepeatClass(t *testing.T) {
	repeats := []string{wire.AdminCreateDatabase, wire.AdminCreateBucket, wire.AdminDescribeBucket, wire.AdminShowBuckets,
		wire.AdminShowDatabases, wire.AdminDescribeDatabase, wire.AdminDescribeNode, wire.AdminSeedingStatus, wire.AdminUpgradeStatus,
		wire.AdminShowUsers, wire.AdminDescribeUser, wire.AdminDumpKeepalive, wire.AdminDumpClose}
	// alter_database is sent once: it changes the replication factor, and a repeat after an unknown
	// outcome could answer "already at N" or a refusal that hides the first result.
	once := []string{wire.AdminAlterBucket, wire.AdminAlterDatabase, wire.AdminDropBucket, wire.AdminJoin, wire.AdminPromote, wire.AdminLeave,
		wire.AdminRemoveNode, wire.AdminReplaceNode, wire.AdminSeedingRetry, wire.AdminSeedingForget,
		wire.AdminCreateUser, wire.AdminAlterUser, wire.AdminDropUser, wire.AdminGrantRole, wire.AdminRevokeRole, wire.AdminFinalize, wire.AdminSyncDatabase,
		wire.AdminDumpOpen, wire.AdminAlterCluster}
	for _, cmd := range wire.AdminCommands() {
		inRepeats, inOnce := slices.Contains(repeats, cmd), slices.Contains(once, cmd)
		if inRepeats == inOnce {
			t.Errorf("%s has no repeat decision here (or two): add it to repeats or once", cmd)
		}
		if got := adminRepeats(cmd); got != inRepeats {
			t.Errorf("adminRepeats(%s) = %v, the decision here is %v", cmd, got, inRepeats)
		}
	}
	if len(repeats)+len(once) != len(wire.AdminCommands()) {
		t.Errorf("the decisions here name %d verbs and the wire has %d", len(repeats)+len(once), len(wire.AdminCommands()))
	}
	if adminRepeats("a_verb_added_later") {
		t.Error("an unknown verb is repeated; it must never be assumed safe")
	}
}

// TestARepeatedCallTellsTheCallerWhatItWaitsFor: a call refused NO_QUORUM is sent again
// silently from the caller's side, so a front end that prints nothing looks hung for up to the
// request timeout. OnRetry is called once after the first refusal, with the code and the limit.
// [BREAK: never call OnRetry]
func TestARepeatedCallTellsTheCallerWhatItWaitsFor(t *testing.T) {
	var mu sync.Mutex
	var notices []RetryNotice
	server := startRefusingAdminForOptions(t, cluster.CodeNoQuorum, 3)
	options := server.options()
	options.RequestTimeout = 20 * time.Second
	options.OnRetry = func(notice RetryNotice) {
		mu.Lock()
		defer mu.Unlock()
		notices = append(notices, notice)
	}
	client, err := Dial(testContext(t), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.ShowDatabases(testContext(t), PageRequest{}); err != nil {
		t.Fatalf("refused three times and then answered, the call failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(notices) != 1 {
		t.Fatalf("OnRetry was called %d times for three quick refusals, want once", len(notices))
	}
	if notices[0].Code != cluster.CodeNoQuorum || notices[0].Attempt != 1 || notices[0].Limit <= 0 {
		t.Fatalf("the notice is %+v, want NO_QUORUM, attempt 1 and a limit", notices[0])
	}
}

// TestAPermanentNoQuorumReturnsTheLastRefusalUnchangedAfterTheDeadline: the waiting ends at the
// request timeout and the caller gets the node's own refusal text, not a bare timeout.
func TestAPermanentNoQuorumReturnsTheLastRefusalUnchangedAfterTheDeadline(t *testing.T) {
	var calls atomic.Int64
	server := startRefusingAdminForOptions(t, cluster.CodeNoQuorum, 1_000_000)
	options := server.options()
	options.RequestTimeout = 600 * time.Millisecond
	options.OnRetry = func(RetryNotice) { calls.Add(1) }
	client, err := Dial(testContext(t), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	_, err = client.ShowDatabases(testContext(t), PageRequest{})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum || refusal.Message != "the lease round ran late; retry in a moment" {
		t.Fatalf("returned %v, want the node's NO_QUORUM refusal text unchanged", err)
	}
	if calls.Load() < 1 {
		t.Fatal("OnRetry was never called while the call waited")
	}
}
