package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests pin what a ring node answers on the paths it shares with the
// earlier cluster engine, which no ring node builds (Server.cluster is nil on
// every start). Each of them reads an answer today's code gives only because
// of a `s.cluster == nil` branch, so each must stay green, unedited or with
// the one edit its comment names, when that engine and its branches are
// removed. None of them names a declaration of the engine.

// ringPinMember starts a one-member ring cluster node and returns it with a
// connection logged in as its root. The node is stopped with the test.
func ringPinMember(t *testing.T) (*Service, *tcpServerClient) {
	t.Helper()
	qs, root := ringMemberWithRoot(t, t.TempDir(), ringClusterPeerPort(t), true)
	t.Cleanup(func() { _ = qs.Stop() })
	return qs, root
}

// ringPinNodes is the two layouts a ring node starts in: without a cluster,
// and as a cluster member.
func ringPinNodes(t *testing.T) map[string]*Service {
	t.Helper()
	plain, _ := newTCPEnabledServer(t, nil)
	member, _ := ringPinMember(t)
	return map[string]*Service{"node without a cluster": plain, "cluster member": member}
}

// TestRingNodeRefusesNodeAuth: the username-and-password AUTH of the node
// identity is refused by every ring node, whatever password it carries, and
// the session it arrived on holds no identity afterwards, so a connection to
// the internode port gains nothing from presenting the node's name.
func TestRingNodeRefusesNodeAuth(t *testing.T) {
	for layout, qs := range ringPinNodes(t) {
		t.Run(layout, func(t *testing.T) {
			// A token file an earlier build left in the data directory must not
			// become a credential either.
			leftover := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
			if err := os.WriteFile(filepath.Join(qs.config.Storage.DataDir, "cluster.token"), []byte(leftover+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, password := range []string{"", "any-cluster-token", leftover} {
				// At the handler the internode listener serves, on a session of that listener.
				sess := &transport.Session{Peer: true}
				payload, err := bson.Marshal(&AuthRequest{Username: NodeUser, Password: password})
				if err != nil {
					t.Fatal(err)
				}
				reply, err := qs.handler(transport.WithSession(context.Background(), sess), transport.NewFrame(transport.OpAuth, payload))
				if err != nil {
					t.Fatalf("node AUTH with password %q: handler error %v", password, err)
				}
				fail := authFailOf(t, reply)
				if transport.AuthFailReason(fail.Reason) != transport.AuthFailCredentials || fail.Message != "invalid cluster token" {
					t.Errorf("node AUTH with password %q was refused as reason %d %q, want CREDENTIALS %q",
						password, fail.Reason, fail.Message, "invalid cluster token")
				}
				if identity, authenticated := sess.Identity(); authenticated {
					t.Fatalf("node AUTH with password %q left the session authenticated as %q with grants %+v: "+
						"a ring node gives nobody the node identity", password, identity.Username, identity.Grants)
				}

				// And over the internode listener itself.
				conn := dialInternode(t, qs)
				wireReply := conn.callRaw(transport.OpAuth, &AuthRequest{Username: NodeUser, Password: password})
				if wireReply.Opcode != transport.OpAuthFail {
					t.Fatalf("node AUTH with password %q on the internode listener was answered %s %q, want AUTH_FAIL",
						password, wireReply.Opcode, wireReply.Payload)
				}
				if answer, served := conn.tryCall(transport.OpListDBs, &ListDatabasesRequest{}); served && answer.Opcode != transport.OpError {
					t.Fatalf("after a refused node AUTH the internode connection was served a database listing (%s %q)",
						answer.Opcode, answer.Payload)
				}
			}
		})
	}
}

// dialInternode connects to qs's internode listener.
func dialInternode(t *testing.T, qs *Service) *tcpServerClient {
	t.Helper()
	addr := qs.internodeTCPLn.Addr().String()
	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "server test internode client"}}, addr)
	if err != nil {
		t.Fatalf("client TLS config: %v", err)
	}
	conn, err := tls.Dial("tcp", addr, tlsCfg)
	if err != nil {
		t.Fatalf("dial the internode listener %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &tcpServerClient{t: t, conn: conn, br: bufio.NewReader(conn)}
}

// tryCall sends one frame and returns the answer, or false when the server
// closed the connection instead of answering.
func (c *tcpServerClient) tryCall(op transport.Opcode, req any) (*transport.Frame, bool) {
	c.t.Helper()
	payload, err := bson.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal %s request: %v", op, err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := c.conn.Write(transport.NewFrame(op, payload).Encode()); err != nil {
		return nil, false
	}
	answer, err := transport.DecodeFrame(c.br)
	if err != nil {
		return nil, false
	}
	return answer, true
}

// oldModeProbe is one frame of the earlier cluster mode and the session it is
// sent on.
type oldModeProbe struct {
	op      transport.Opcode
	session string // "member": an internode session holding the node identity; "root": a user session holding root
	request map[string]interface{}
}

// oldModeProbes is every opcode the earlier cluster mode added to NewHandler:
// the eight a member sent another and the three an operator sent. No node of
// this build has a handler for any of them: each is answered with the one
// refusal, ErrOldClusterOpcode, as an error frame. The member rows are sent on
// the most a peer could ever hold, a session with the node identity, which
// TestRingNodeRefusesNodeAuth shows no connection obtains.
var oldModeProbes = []oldModeProbe{
	{transport.OpGossip, "member", map[string]interface{}{"token": "t", "node_id": "node-b", "addr": "192.0.2.2:7000"}},
	{transport.OpReplPush, "member", map[string]interface{}{"token": "t", "from_node": "node-b"}},
	{transport.OpClusterPropose, "member", map[string]interface{}{"token": "t"}},
	{transport.OpMembershipChange, "member", map[string]interface{}{"token": "t", "from_node": "node-b", "phase": "prepare"}},
	{transport.OpMigrateStart, "member", map[string]interface{}{"token": "t", "database": "app", "bucket": "users"}},
	{transport.OpMigrateData, "member", map[string]interface{}{"token": "t", "database": "app", "bucket": "users"}},
	{transport.OpMigrateDone, "member", map[string]interface{}{"token": "t", "database": "app", "bucket": "users"}},
	{transport.OpVersionedGet, "member", map[string]interface{}{"token": "t", "database": "app", "bucket": "users", "key": "ada"}},
	{transport.OpMigrate, "member", map[string]interface{}{"database": "app", "bucket": "users"}},
	{transport.OpClusterAdd, "root", map[string]interface{}{"address": "node-b@192.0.2.2:7000"}},
	{transport.OpClusterRemove, "root", map[string]interface{}{"node_id": "node-b"}},
	{transport.OpMigrate, "root", map[string]interface{}{"database": "app", "bucket": "users"}},
}

// TestRingNodeRefusesEveryOldModeOpcode: the eleven opcodes of the earlier
// cluster mode are refused by a ring node with one error frame: the opcode's
// name, then the sentence that says the mode is gone and names the ring's
// commands. None of them changes anything: the ring's member list, the node
// listing, the legacy catalog and the data directory's old-mode files are as
// they were. A user without the cluster role is refused permission before the
// operator's opcodes are refused as gone, as before.
func TestRingNodeRefusesEveryOldModeOpcode(t *testing.T) {
	probed := map[transport.Opcode]bool{}
	for _, probe := range oldModeProbes {
		probed[probe.op] = true
	}
	if len(probed) != 11 {
		t.Fatalf("the table probes %d opcodes, want the eleven of the earlier cluster mode", len(probed))
	}
	for _, fix := range []string{"'join <node>@<host:port>'", "'remove-node <node>'", "'status'", "Nothing was read or changed"} {
		if !strings.Contains(ErrOldClusterOpcode.Error(), fix) {
			t.Errorf("the refusal does not say %s: %s", fix, ErrOldClusterOpcode)
		}
	}
	for layout, qs := range ringPinNodes(t) {
		t.Run(layout, func(t *testing.T) {
			before := oldModeFootprint(t, qs)
			for _, probe := range oldModeProbes {
				sess := &transport.Session{}
				switch probe.session {
				case "member":
					sess.Peer = true
					sess.SetIdentity(transport.Identity{Username: NodeUser, Grants: []transport.ScopedGrant{{Role: roleRoot, DB: "*"}}})
				case "root":
					sess.SetIdentity(transport.Identity{Username: "root", Grants: []transport.ScopedGrant{{Role: roleRoot, DB: "*"}}})
				}
				payload, err := bson.Marshal(probe.request)
				if err != nil {
					t.Fatal(err)
				}
				reply, err := qs.handler(transport.WithSession(context.Background(), sess), transport.NewFrame(probe.op, payload))
				if err != nil {
					t.Errorf("%s on a %s session: handler error %v, want an answered refusal", probe.op, probe.session, err)
					continue
				}
				if reply.Opcode != transport.OpError {
					t.Errorf("%s on a %s session was answered %s %q, want ERROR", probe.op, probe.session, reply.Opcode, reply.Payload)
					continue
				}
				var answer ErrorResponse
				if err := bson.Unmarshal(reply.Payload, &answer); err != nil {
					t.Errorf("%s: decoding the answer: %v", probe.op, err)
					continue
				}
				if want := "opcode " + probe.op.String() + ": " + ErrOldClusterOpcode.Error(); answer.Message != want {
					t.Errorf("%s on a %s session said %q, want %q", probe.op, probe.session, answer.Message, want)
				}
				if transport.ErrorCode(answer.Code) != transport.ErrInvalidArgument {
					t.Errorf("%s on a %s session carried code %d, want INVALID_ARGUMENT (%d)", probe.op, probe.session, answer.Code, transport.ErrInvalidArgument)
				}
			}
			// The gate still stands in front of the refusal for an operator's opcode.
			reader := &transport.Session{}
			reader.SetIdentity(transport.Identity{Username: "ada", Grants: []transport.ScopedGrant{{Role: "read", DB: "app"}}})
			for _, op := range []transport.Opcode{transport.OpClusterAdd, transport.OpClusterRemove, transport.OpMigrate} {
				payload, err := bson.Marshal(map[string]interface{}{"database": "app", "bucket": "users"})
				if err != nil {
					t.Fatal(err)
				}
				reply, err := qs.handler(transport.WithSession(context.Background(), reader), transport.NewFrame(op, payload))
				if err != nil {
					t.Fatalf("%s from a reader: handler error %v", op, err)
				}
				var answer ErrorResponse
				if err := bson.Unmarshal(reply.Payload, &answer); err != nil {
					t.Fatalf("%s from a reader: decoding the answer: %v", op, err)
				}
				if reply.Opcode != transport.OpError || transport.ErrorCode(answer.Code) != transport.ErrPermissionDenied {
					t.Errorf("%s from a user without the cluster role was answered %s code %d %q, want a permission refusal",
						op, reply.Opcode, answer.Code, answer.Message)
				}
			}
			if after := oldModeFootprint(t, qs); after != before {
				t.Errorf("the refused frames changed the node:\n before: %s\n after:  %s", before, after)
			}
		})
	}
}

// oldModeFootprint is everything a frame of the earlier cluster mode could
// have changed on a node, as one comparable line.
func oldModeFootprint(t *testing.T, qs *Service) string {
	t.Helper()
	var facts []string
	state := qs.ringNode.State()
	for _, member := range state.Members {
		facts = append(facts, "member "+member.ID+"@"+member.DataAddr)
	}
	for _, node := range qs.core.KnownNodes() {
		facts = append(facts, "known node "+node.NodeID)
	}
	listed, err := qs.core.ListDatabases(ListDatabasesRequest{})
	if err != nil {
		t.Fatalf("ListDatabases: %v", err)
	}
	for _, database := range listed.Databases {
		facts = append(facts, "legacy database "+database.Name)
	}
	for _, name := range []string{"wal", "membership.json", "cluster.token", "replication-state.bson"} {
		if _, err := os.Stat(filepath.Join(qs.config.Storage.DataDir, name)); err == nil {
			facts = append(facts, "file "+name)
		}
	}
	return strings.Join(facts, "; ")
}

// TestRingNodeHealthHasNoOldModeFields: a ring node's health answer carries
// none of the earlier cluster mode's fields: no membership line or detail, no
// duplicate-id notes, no write-ahead-log block (the ring reports its log
// through membership_facts and the capacity rows), no memtable disagreements,
// and no store refusal on a healthy store.
func TestRingNodeHealthHasNoOldModeFields(t *testing.T) {
	_, root := ringPinMember(t)
	frame := root.callRaw(transport.OpHealthCheck, &HealthRequest{})
	if frame.Opcode == transport.OpError {
		t.Fatalf("health check refused: %q", frame.Payload)
	}
	var health map[string]interface{}
	if err := bson.Unmarshal(frame.Payload, &health); err != nil {
		t.Fatalf("decoding the health answer: %v", err)
	}
	if _, present := health["bucketcount"]; !present {
		t.Fatalf("the health answer has no bucketcount; the test no longer reads the document it means to: %v", health)
	}
	for _, field := range []string{"membership", "membership_detail", "duplicates", "wal", "store_refusal"} {
		if value, present := health[field]; present {
			t.Errorf("a ring node's health answer carries %s = %v; that field is the earlier cluster mode's", field, value)
		}
	}
	memtable, _ := health["memtable"].(map[string]interface{})
	if memtable == nil {
		t.Fatalf("the health answer has no memtable block: %v", health)
	}
	if differs, present := memtable["differs"]; present {
		t.Errorf("a ring node's health answer lists memtable disagreements with peers: %v", differs)
	}
	if _, present := health["membership_facts"]; !present {
		t.Errorf("a ring cluster member's health answer has no membership_facts, the ring's own membership line: %v", health)
	}
}

// TestRingNodeUserListingNamesItsDriverAddress: the user listing says where a
// client reaches the node that serves user changes: its tcp.listen, with a
// wildcard host replaced by the host of server.listen, and 127.0.0.1 when that
// is a wildcard too. A tcp.listen that is not host:port gives no address and a
// note that says what to set.
func TestRingNodeUserListingNamesItsDriverAddress(t *testing.T) {
	for _, tc := range []struct {
		name, serverListen, tcpListen, want string
		noted                               bool
	}{
		{"explicit driver host", "192.0.2.7:7000", "198.51.100.4:7433", "198.51.100.4:7433", false},
		{"wildcard driver host takes the server.listen host", "192.0.2.7:7000", "0.0.0.0:7433", "192.0.2.7:7433", false},
		{"empty driver host takes the server.listen host", "192.0.2.7:7000", ":7433", "192.0.2.7:7433", false},
		{"both wildcards give loopback", "0.0.0.0:7000", "0.0.0.0:7433", "127.0.0.1:7433", false},
		{"malformed tcp.listen", "192.0.2.7:7000", "7433", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Built and not started: the address is read from configuration, and
			// nothing here binds the documentation addresses.
			qs := newCapacityService(t, func(cfg *config.Config) {
				cfg.Server.NodeID = "node-a"
				cfg.Server.Listen = tc.serverListen
				cfg.TCP.Listen = tc.tcpListen
				cfg.Cluster.Enabled = true
				// A wildcard peer listener must say what its peers dial.
				cfg.Cluster.Advertise = "192.0.2.7:7000"
			}, nil)
			reply, err := qs.handler(context.Background(), requestFrame(t, transport.OpUserList, UserListRequest{}))
			if err != nil {
				t.Fatalf("user list: %v", err)
			}
			if reply.Opcode != transport.OpUserList {
				t.Fatalf("user list was answered %s %q", reply.Opcode, reply.Payload)
			}
			var listing UserListResponse
			if err := bson.Unmarshal(reply.Payload, &listing); err != nil {
				t.Fatalf("decoding the user listing: %v", err)
			}
			if listing.Master != "node-a" || listing.MasterAddr != tc.want {
				t.Errorf("master, master_addr = %q, %q; want %q, %q", listing.Master, listing.MasterAddr, "node-a", tc.want)
			}
			if noted := listing.MasterAddrNote != ""; noted != tc.noted {
				t.Errorf("master_addr_note = %q; want a note: %v", listing.MasterAddrNote, tc.noted)
			}
		})
	}
}

// ringNodeSeries is every hoarddb_ metric family a ring node's /metrics can
// list: the families its gatherers describe, whether or not a series of a
// labelled family has been observed yet. The removal of the earlier cluster
// engine took the families it alone wrote out of it and nothing else. A change
// that adds, renames or removes a metric edits this list in the same commit.
var ringNodeSeries = []string{
	"hoarddb_apply_failures_not_replayed_total",
	"hoarddb_apply_failures_owed",
	"hoarddb_auth_config_version",
	"hoarddb_batch_answers_trimmed_total",
	"hoarddb_batch_forwards_total",
	"hoarddb_batch_items",
	"hoarddb_batch_items_in_flight",
	"hoarddb_batch_items_total",
	"hoarddb_batch_requests_total",
	"hoarddb_expiry_backlog",
	"hoarddb_expiry_orphans_total",
	"hoarddb_expiry_removed_total",
	"hoarddb_field_type_mismatches_accepted_total",
	"hoarddb_field_type_refusals_total",
	"hoarddb_index_orphan_skips_total",
	"hoarddb_index_unique_refusals_total",
	"hoarddb_indexes",
	"hoarddb_internode_in_flight",
	"hoarddb_node_blob_disk_size_bytes",
	"hoarddb_node_blob_disk_used_bytes",
	"hoarddb_node_buckets",
	"hoarddb_node_capacity_last_sample_timestamp_seconds",
	"hoarddb_node_capacity_ratio",
	"hoarddb_node_capacity_sample_errors_total",
	"hoarddb_node_capacity_threshold_ratio",
	"hoarddb_node_data_bytes",
	"hoarddb_node_disk_size_bytes",
	"hoarddb_node_disk_used_bytes",
	"hoarddb_node_encryption_info",
	"hoarddb_node_encryption_sealed",
	"hoarddb_node_log_bytes",
	"hoarddb_node_log_reclaimable_bytes",
	"hoarddb_node_log_segments",
	"hoarddb_node_memory_anon_bytes",
	"hoarddb_node_memory_limit_bytes",
	"hoarddb_node_memory_mappings",
	"hoarddb_node_memory_mappings_limit",
	"hoarddb_node_memtable_bytes",
	"hoarddb_node_seed_bytes_total",
	"hoarddb_node_seed_retries_total",
	"hoarddb_node_slots_ready",
	"hoarddb_node_slots_retired",
	"hoarddb_node_slots_seeding",
	"hoarddb_query_admission_wait_seconds",
	"hoarddb_query_cancelled_total",
	"hoarddb_query_forwarded_in_flight",
	"hoarddb_query_in_flight",
	"hoarddb_query_result_too_large_total",
	"hoarddb_queue_claimed_entries_total",
	"hoarddb_queue_claims_entry_too_large_total",
	"hoarddb_queue_claims_total",
	"hoarddb_queue_dead_discarded_total",
	"hoarddb_queue_dead_requeued_total",
	"hoarddb_queue_empty_claims_unlogged_total",
	"hoarddb_queue_entries_dead_lettered_total",
	"hoarddb_queue_entries_returned_total",
	"hoarddb_queue_lease_clock_steps_total",
	"hoarddb_queue_lease_settlements_total",
	"hoarddb_reclaim_files_unlinked_total",
	"hoarddb_reclaim_keys_deleted_total",
	"hoarddb_reclaim_keys_visited_total",
	"hoarddb_reclaim_oldest_pending_seconds",
	"hoarddb_reclaim_pending_records",
	"hoarddb_replica_constraint_disagreements_total",
	"hoarddb_replica_divergences_total",
	"hoarddb_request_duration_seconds",
	"hoarddb_request_faults_recovered_total",
	"hoarddb_request_in_flight",
	"hoarddb_requests_total",
	"hoarddb_response_frame_too_large_total",
	"hoarddb_ring_operations_total",
	"hoarddb_ring_pairs_behind",
	"hoarddb_ring_pairs_catching_up",
	"hoarddb_ring_pairs_shipping",
	"hoarddb_ring_refusals_total",
	"hoarddb_ring_store_many_elements_total",
	"hoarddb_ring_store_many_ops_total",
	"hoarddb_ring_wal_buffered_barrier_fsyncs_total",
	"hoarddb_ring_wal_buffered_capped_writes_total",
	"hoarddb_ring_wal_buffered_flush_failures_total",
	"hoarddb_ring_wal_buffered_flushes_total",
	"hoarddb_ring_wal_buffered_unsynced_seconds",
	"hoarddb_store_damaged_reads_total",
	"hoarddb_ttl_backlog_estimate",
	"hoarddb_ttl_sweep_budget_exhausted_total",
	"hoarddb_ttl_sweep_documents_total",
	"hoarddb_ttl_sweep_duration_seconds",
	"hoarddb_update_guard_total",
	"hoarddb_write_pipeline_drain_wait_seconds_total",
	"hoarddb_write_pipeline_drains_total",
}

// TestRingNodeMetricSeriesList: the hoarddb_ families a ring cluster member
// exposes are exactly ringNodeSeries.
func TestRingNodeMetricSeriesList(t *testing.T) {
	qs, _ := ringPinMember(t)
	exposed := exposedMetricFamilies(t, qs.core)
	listed := map[string]bool{}
	for _, name := range ringNodeSeries {
		listed[name] = true
	}
	var unlisted, gone []string
	for name := range exposed {
		if !listed[name] {
			unlisted = append(unlisted, name)
		}
	}
	for name := range listed {
		if !exposed[name] {
			gone = append(gone, name)
		}
	}
	sort.Strings(unlisted)
	sort.Strings(gone)
	if len(unlisted) > 0 {
		t.Errorf("a ring node exposes metric families ringNodeSeries does not list; add them to the list: %v", unlisted)
	}
	if len(gone) > 0 {
		t.Errorf("ringNodeSeries lists metric families a ring node no longer exposes; "+
			"remove them from the list if the removal is meant (and record it in CHANGELOG.md): %v", gone)
	}
}

// exposedMetricFamilies is every hoarddb_ metric family s's /metrics can list:
// the families its gatherers describe, and any they gather without describing.
func exposedMetricFamilies(t *testing.T, s *Server) map[string]bool {
	t.Helper()
	gatherers, ok := metricsGatherer(s).(prometheus.Gatherers)
	if !ok {
		t.Fatalf("metricsGatherer returned %T; this helper reads each gatherer's descriptions", metricsGatherer(s))
	}
	exposed := map[string]bool{}
	for _, gatherer := range gatherers {
		collector, describes := gatherer.(prometheus.Collector)
		if !describes {
			t.Fatalf("a metrics gatherer of type %T does not describe its families; read its names another way", gatherer)
		}
		descriptions := make(chan *prometheus.Desc, 1024)
		go func() {
			collector.Describe(descriptions)
			close(descriptions)
		}()
		for description := range descriptions {
			if name := metricFamilyName(description); strings.HasPrefix(name, "hoarddb_") {
				exposed[name] = true
			}
		}
		families, err := gatherer.Gather()
		if err != nil {
			t.Fatalf("gathering: %v", err)
		}
		for _, family := range families {
			if name := family.GetName(); strings.HasPrefix(name, "hoarddb_") {
				exposed[name] = true
			}
		}
	}
	return exposed
}

// metricFamilyName reads the family name out of a description, which
// prometheus exposes only in its String form.
func metricFamilyName(description *prometheus.Desc) string {
	text := description.String()
	_, afterKey, found := strings.Cut(text, `fqName: "`)
	if !found {
		return ""
	}
	name, _, _ := strings.Cut(afterKey, `"`)
	return name
}
