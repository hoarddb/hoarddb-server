package control

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// controlWait is the longest peer-side wait a control kind may have before it answers.
type controlWait string

const (
	// waitNone: the peer answers from its own local state, with no round and no apply.
	waitNone controlWait = "none"
	// waitQuorum: the peer runs a quorum round, the same round a LEASE_REQ's grant makes, bounded
	// by raft_leader_lease_ms.
	waitQuorum controlWait = "quorum"
	// waitApply: the peer answers only after its FSM applied a committed command, so the answer
	// waits on that apply and has no bound of its own (BUG-1031).
	waitApply controlWait = "apply"
	// waitDial: the peer runs a membership operation that may dial another node.
	waitDial controlWait = "dial"
	// waitSignature: the peer signs an entry before answering.
	waitSignature controlWait = "signature"
)

// controlConnection is the connection a kind travels on.
type controlConnection string

const (
	// sharedConnection is Control.client, one connection and one call at a time per member; this
	// node's lease renewals and probes use it, so a call that holds its turn for seconds lapses
	// the lease of a healthy node (BUG-1031).
	sharedConnection controlConnection = "shared"
	// ownConnection is a connection opened for one call and closed on return
	// (Control.callOnOwnConnection).
	ownConnection controlConnection = "own"
)

// The helpers in this package a sender may use; the table names one per kind. A kind that encodes
// its own message instead of calling a helper names the enclosing method (helperCallNotice).
const (
	helperCall          = "call"
	helperCallTimed     = "callTimed"
	helperCallNotice    = "callNotice"
	helperOwnConnection = "callOnOwnConnection"
)

// controlKindPolicy is one row of the classification table BUG-1036 asks for: the connection a
// kind travels on, the longest peer-side wait it may have, the helper that sends it, and why.
type controlKindPolicy struct {
	kind       byte
	wire       string
	connection controlConnection
	wait       controlWait
	helper     string
	reason     string
}

// controlKindPolicies classifies every control kind Control sends or answers. It is the thing a
// new call site must edit: TestEveryControlKindDeclaresAConnectionPolicy fails a kind that has no
// row, a row that no longer matches the code, and a kind whose peer may wait on an apply while it
// sits on the shared client.
var controlKindPolicies = []controlKindPolicy{
	{
		kind: transport.KindLeaseReq, wire: "LEASE_REQ",
		connection: sharedConnection, wait: waitQuorum, helper: helperCallTimed,
		reason: "Control.grant runs Config.VerifyLeader, a quorum round, and never the FSM (F4); the ask waits only for the turn its own round needs",
	},
	{
		kind: transport.KindReadIndexReq, wire: "READ_INDEX_REQ",
		connection: sharedConnection, wait: waitQuorum, helper: helperCall,
		reason: "F4: cluster/wire/node_cluster.go:Node.newControl wires ReadIndex: to Raft.ReadIndexIfApplied, which starts the term's barrier on its own goroutine and refuses at once while it is pending, so only the quorum round holds the turn; if that wiring becomes Raft.ReadIndex this kind waits on an apply and must move to callOnOwnConnection",
	},
	{
		kind: transport.KindProbe, wire: "PROBE",
		connection: sharedConnection, wait: waitNone, helper: helperCall,
		reason: "Control.Handle answers Probe from Committed() and State() with no wait; AppliedStateSeq sends the same kind",
	},
	{
		kind: transport.KindFailureReport, wire: "FAILURE_REPORT",
		connection: sharedConnection, wait: waitNone, helper: helperCall,
		reason: "Config.ReportReceived hands the report to the supervisor, whose probes, reports and member-state proposals run on goroutines it spawns",
	},
	{
		kind: transport.KindClusterNotice, wire: "CLUSTER_NOTICE",
		connection: sharedConnection, wait: waitNone, helper: helperCallNotice,
		reason: "Config.NoticeReceived is a channel signal, and a missed notice is repaired by the next frame's epoch",
	},
	{
		kind: transport.KindRelayProposal, wire: "RELAY_PROPOSAL",
		connection: ownConnection, wait: waitApply, helper: helperOwnConnection,
		reason: "the leader answers only after Node.applyAsLeader applied the command, which is BUG-1031's instance",
	},
	{
		kind: transport.KindMembershipRelay, wire: "MEMBERSHIP_RELAY",
		connection: ownConnection, wait: waitDial, helper: helperOwnConnection,
		reason: "Node.serveMembershipRelay runs several Raft operations on the leader, the last of which applies, and a join may dial another node",
	},
	{
		kind: transport.KindPepperRequest, wire: "PEPPER_REQUEST",
		connection: ownConnection, wait: waitApply, helper: helperOwnConnection,
		reason: "Node.servePepper re-reads the asker's committed row before answering, so it waits on an apply, and it may dial a member that holds the key",
	},
	{
		kind: transport.KindVoteSignRequest, wire: "VOTE_SIGN_REQUEST",
		connection: ownConnection, wait: waitSignature, helper: helperOwnConnection,
		reason: "Node.serveVoteSign signs the ledger entry before answering",
	},
}

// leaseAskBound is the deadline a lease ask gets while another kind is held. It is a bound, not a
// wait: an ask that queues behind a shared-client call fails at it, and one that does not answers
// at once.
const leaseAskBound = 500 * time.Millisecond

// TestEveryControlKindDeclaresAConnectionPolicy is BUG-1036's guard. One control connection per
// member carries one call at a time, and this node's lease renewals use it (BUG-1031), so every
// kind Control sends or answers must say which connection it travels on and what its peer may wait
// for. It fails a kind with no row, a row the code no longer matches, a kind whose peer may wait on
// an apply, a dial or a signature while on the shared client, and a Control method that sends a
// kind through a helper its row does not name.
func TestEveryControlKindDeclaresAConnectionPolicy(t *testing.T) {
	kinds := transportControlKinds(t)
	sites, answered := controlCallSites(t, kinds)
	policies := controlPolicyByKind(t)

	inCode := map[byte]transportKind{}
	for _, site := range sites {
		inCode[site.kind.kind] = site.kind
	}
	for kind, message := range answered {
		inCode[kind] = message
	}
	for kind, message := range inCode {
		if _, ok := policies[kind]; !ok {
			t.Errorf("%s %s (kind 0x%02x) reaches a peer with no row in controlKindPolicies: add a row saying which connection it travels on, what its peer may wait for, which helper sends it, and why",
				message.typeName, message.constName, kind)
		}
	}
	for _, row := range controlKindPolicies {
		if _, ok := inCode[row.kind]; !ok {
			t.Errorf("controlKindPolicies has a row for %s (kind 0x%02x), but no Control method sends or answers it: drop the row or add the call site",
				row.wire, row.kind)
		}
		if row.wait != waitNone && row.wait != waitQuorum && row.connection == sharedConnection {
			t.Errorf("%s is on the shared client, but its peer may wait on %q: a call that long holds the turn the lease ask needs (BUG-1031); send it through Control.callOnOwnConnection",
				row.wire, row.wait)
		}
		if own := row.connection == ownConnection; own != (row.helper == helperOwnConnection) {
			t.Errorf("%s says connection %q but helper %q: the shared client's helpers are %s, %s and %s, and %s is the only own-connection helper",
				row.wire, row.connection, row.helper, helperCall, helperCallTimed, helperCallNotice, helperOwnConnection)
		}
	}
	for _, site := range sites {
		row, ok := policies[site.kind.kind]
		if !ok {
			continue // the missing row is reported above
		}
		if site.helper != row.helper {
			t.Errorf("Control.%s sends %s through %s, but its row names %s: a kind travels on the connection its row declares, so change the call site or the row",
				site.funcName, row.wire, site.helper, row.helper)
		}
	}
	// READ_INDEX_REQ's row is the one that is also documentation: its safety rests on a symbol
	// outside this package, so the row must keep naming it for the next reader.
	readIndex := policies[transport.KindReadIndexReq]
	for _, symbol := range []string{"Node.newControl", "ReadIndexIfApplied"} {
		if !strings.Contains(readIndex.reason, symbol) {
			t.Errorf("the READ_INDEX_REQ row no longer names %s: it is what keeps the kind off an apply wait (F4), and moving Raft.ReadIndexIfApplied back to Raft.ReadIndex makes the kind wait on the peer's apply", symbol)
		}
	}
}

// TestEveryOwnConnectionKindLeavesTheLeaseAskFree is the behavioural half of BUG-1036, and the
// generalisation of TestALeaseAskIsNotHeldUpByARelayProposal: the table says these kinds travel on
// a connection of their own, so holding one must not queue a lease ask behind it. It fails if one
// of them is changed back to the shared client, because the held call then holds the turn.
func TestEveryOwnConnectionKindLeavesTheLeaseAskFree(t *testing.T) {
	for _, row := range controlKindPolicies {
		if row.connection != ownConnection {
			continue
		}
		t.Run(row.wire, func(t *testing.T) {
			tc := newCluster(t, "b", "a", "b")
			leader, follower := tc.nodes["b"], tc.nodes["a"].control
			held, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unstall := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unstall)
			hold := func(ctx context.Context) {
				close(held)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			send := sendOwnKind(t, follower, leader, row.kind, hold)
			sendDone := make(chan error, 1)
			go func() { sendDone <- send(testCtx(t)) }()
			select {
			case <-held:
			case err := <-sendDone:
				t.Fatalf("the %s ended before it reached the peer's handler: %v", row.wire, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), leaseAskBound)
			defer cancel()
			_, round, err := follower.AskLeaseRound(ctx, leaseConfig, follower.cfg.Clock.BootNow())
			if err != nil {
				t.Fatalf("a lease ask behind an in-flight %s failed (turn held by %q): %v", row.wire, transport.HolderName(round.Turn.Holder), err)
			}
			unstall()
			if err := <-sendDone; err != nil {
				t.Fatalf("the %s itself failed: %v", row.wire, err)
			}
		})
	}
}

// controlPolicyByKind indexes the table, refusing two rows for one kind.
func controlPolicyByKind(t *testing.T) map[byte]controlKindPolicy {
	t.Helper()
	byKind := map[byte]controlKindPolicy{}
	for _, row := range controlKindPolicies {
		if prior, ok := byKind[row.kind]; ok {
			t.Fatalf("controlKindPolicies has two rows for kind 0x%02x: %s and %s", row.kind, prior.wire, row.wire)
		}
		byKind[row.kind] = row
	}
	return byKind
}

// sendOwnKind installs the peer's handler for kind, which holds until released, and returns the
// client call that sends it. A row marked own with no case here fails the test: the table would
// claim a behaviour nothing checks.
func sendOwnKind(t *testing.T, follower *Control, leader *testNode, kind byte, hold func(context.Context)) func(context.Context) error {
	t.Helper()
	switch kind {
	case transport.KindRelayProposal:
		leader.relay = func(ctx context.Context, _ transport.RelayProposal) transport.RelayReply {
			hold(ctx)
			return transport.RelayReply{Status: transport.RelayApplied}
		}
		return func(ctx context.Context) error {
			_, err := follower.RelayProposal(ctx, leader.id, transport.RelayProposal{Kind: 1, Body: []byte{1}})
			return err
		}
	case transport.KindMembershipRelay:
		leader.membership = func(ctx context.Context, _ transport.MembershipRelay) transport.MembershipRelayReply {
			hold(ctx)
			return transport.MembershipRelayReply{Status: transport.MembershipDone, Epoch: 1, StateSeq: 2, Result: "promoted c"}
		}
		return func(ctx context.Context) error {
			_, err := follower.RelayMembership(ctx, leader.id, transport.MembershipRelay{Cmd: transport.MembershipPromote, NodeID: "c"})
			return err
		}
	case transport.KindPepperRequest:
		leader.pepper = func(ctx context.Context, _ transport.PepperRequest) transport.PepperReply {
			hold(ctx)
			return transport.PepperReply{Status: transport.PepperNotHeld}
		}
		return func(ctx context.Context) error {
			_, err := follower.RequestPepper(ctx, leader.id, transport.PepperRequest{Nonce: [transport.PepperNonceLen]byte{1}})
			return err
		}
	case transport.KindVoteSignRequest:
		leader.voteSign = func(ctx context.Context, _ transport.VoteSignRequest) transport.VoteSignReply {
			hold(ctx)
			return transport.VoteSignReply{Message: "this voter signs no entry at that position"}
		}
		return func(ctx context.Context) error {
			_, err := follower.RequestVoteSign(ctx, leader.id, transport.VoteSignRequest{Position: 1})
			return err
		}
	}
	t.Fatalf("%s is marked own in controlKindPolicies, but this test cannot send it: add a case here, or the table is claiming a behaviour nothing checks", transport.HolderName(kind))
	return nil
}

// transportKind is one control message type, its wire kind and its constant.
type transportKind struct {
	kind      byte
	typeName  string
	constName string
}

// transportControlKinds parses the transport package and returns, for every concrete control
// message type, the kind its controlKind method returns.
func transportControlKinds(t *testing.T) map[string]transportKind {
	t.Helper()
	dir := filepath.Join("..", "..", "transport")
	consts, methods := map[string]uint64{}, map[string]string{}
	for _, file := range parseGoDir(t, dir) {
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				if d.Tok != token.CONST {
					continue
				}
				for _, spec := range d.Specs {
					values := spec.(*ast.ValueSpec)
					for index, name := range values.Names {
						if index >= len(values.Values) {
							continue
						}
						literal, ok := values.Values[index].(*ast.BasicLit)
						if !ok || literal.Kind != token.INT {
							continue
						}
						value, err := strconv.ParseUint(literal.Value, 0, 64)
						if err != nil || value > 255 {
							continue // only a kind's constant fits a byte; lengths and bounds do not
						}
						consts[name.Name] = value
					}
				}
			case *ast.FuncDecl:
				receiver, constant, ok := controlKindMethod(d)
				if !ok {
					continue
				}
				methods[receiver] = constant
			}
		}
	}
	if len(methods) < len(controlKindPolicies) {
		t.Fatalf("%s declares %d control message types, fewer than the table's %d rows: the scan's module root is wrong", dir, len(methods), len(controlKindPolicies))
	}
	kinds := map[string]transportKind{}
	for typeName, constName := range methods {
		value, ok := consts[constName]
		if !ok {
			t.Fatalf("%s: (%s).controlKind returns %s, which no const in that package declares as an integer literal", dir, typeName, constName)
		}
		kinds[typeName] = transportKind{kind: byte(value), typeName: typeName, constName: constName}
	}
	return kinds
}

// controlKindMethod reads "func (T) controlKind() byte { return KindX }" and returns T and KindX.
func controlKindMethod(decl *ast.FuncDecl) (receiver, constant string, ok bool) {
	if decl.Name.Name != "controlKind" || decl.Recv == nil || len(decl.Recv.List) != 1 ||
		decl.Type.Params != nil && len(decl.Type.Params.List) != 0 ||
		decl.Type.Results == nil || len(decl.Type.Results.List) != 1 {
		return "", "", false
	}
	recv, isIdent := decl.Recv.List[0].Type.(*ast.Ident)
	if !isIdent || decl.Body == nil || len(decl.Body.List) != 1 {
		return "", "", false
	}
	ret, isReturn := decl.Body.List[0].(*ast.ReturnStmt)
	if !isReturn || len(ret.Results) != 1 {
		return "", "", false
	}
	value, isIdent := ret.Results[0].(*ast.Ident)
	if !isIdent {
		return "", "", false
	}
	return recv.Name, value.Name, true
}

// controlCallSite is one Control method that sends a control message.
type controlCallSite struct {
	kind     transportKind
	helper   string
	funcName string
}

// controlCallSites parses this package's own source: every control message a Control sends and the
// helper it sends it through, and every kind Control.Handle answers.
func controlCallSites(t *testing.T, kinds map[string]transportKind) ([]controlCallSite, map[byte]transportKind) {
	t.Helper()
	var sites []controlCallSite
	answered := map[byte]transportKind{}
	for _, file := range parseGoDir(t, ".") {
		source := transportImportName(file)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			params := paramTypeNames(fn.Type, source)
			if fn.Name.Name == "Handle" && fn.Recv != nil {
				ast.Inspect(fn.Body, func(node ast.Node) bool {
					clause, ok := node.(*ast.CaseClause)
					if !ok {
						return true
					}
					for _, expr := range clause.List {
						if typeName, ok := transportTypeName(expr, source); ok {
							if kind, ok := kinds[typeName]; ok {
								answered[kind.kind] = kind
							}
						}
					}
					return true
				})
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				owner, ok := selector.X.(*ast.Ident)
				if !ok {
					return true
				}
				if owner.Name == "c" && isCallHelper(selector.Sel.Name) {
					if typeName, ok := messageTypeName(call.Args[len(call.Args)-1], params, source); ok {
						if kind, ok := kinds[typeName]; ok {
							sites = append(sites, controlCallSite{kind: kind, helper: selector.Sel.Name, funcName: fn.Name.Name})
						}
					}
				}
				if owner.Name == source && selector.Sel.Name == "NewControlMessage" && len(call.Args) == 2 {
					if typeName, ok := messageTypeName(call.Args[1], params, source); ok {
						if kind, ok := kinds[typeName]; ok {
							sites = append(sites, controlCallSite{kind: kind, helper: fn.Name.Name, funcName: fn.Name.Name})
						}
					}
				}
				return true
			})
		}
	}
	if len(sites) < len(controlKindPolicies) || len(answered) < len(controlKindPolicies) {
		t.Fatalf("found %d senders and %d answered kinds in this package, fewer than the table's %d rows: the scan read the wrong tree", len(sites), len(answered), len(controlKindPolicies))
	}
	return sites, answered
}

// parseGoDir parses every non-test Go file in dir.
func parseGoDir(t *testing.T, dir string) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", filepath.Join(dir, name), err)
		}
		files = append(files, file)
	}
	if len(files) == 0 {
		t.Fatalf("%s holds no non-test Go files: the scan's path is wrong", dir)
	}
	return files
}

// transportImportName is the name a file gives the transport package, "" when it does not import it.
func transportImportName(file *ast.File) string {
	for _, spec := range file.Imports {
		if spec.Path.Value != `"github.com/hoarddb/hoarddb-server/transport"` {
			continue
		}
		if spec.Name != nil {
			return spec.Name.Name
		}
		return "transport"
	}
	return ""
}

// paramTypeNames maps a function's parameters to their transport type names.
func paramTypeNames(signature *ast.FuncType, source string) map[string]string {
	params := map[string]string{}
	if signature.Params == nil {
		return params
	}
	for _, field := range signature.Params.List {
		typeName, ok := transportTypeName(field.Type, source)
		if !ok {
			continue
		}
		for _, name := range field.Names {
			params[name.Name] = typeName
		}
	}
	return params
}

// transportTypeName returns the transport type name an expression names.
func transportTypeName(expr ast.Expr, source string) (string, bool) {
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		if owner, ok := e.X.(*ast.Ident); ok && source != "" && owner.Name == source {
			return e.Sel.Name, true
		}
	case *ast.StarExpr:
		return transportTypeName(e.X, source)
	}
	return "", false
}

// messageTypeName returns the transport type an argument carries: a literal's type, or a
// parameter's declared type. An interface parameter (transport.ControlMessage) names no one kind.
func messageTypeName(expr ast.Expr, params map[string]string, source string) (string, bool) {
	switch e := expr.(type) {
	case *ast.UnaryExpr:
		return messageTypeName(e.X, params, source)
	case *ast.ParenExpr:
		return messageTypeName(e.X, params, source)
	case *ast.CompositeLit:
		return transportTypeName(e.Type, source)
	case *ast.Ident:
		typeName, ok := params[e.Name]
		return typeName, ok
	}
	return "", false
}

// isCallHelper reports whether name is a helper on Control that carries a control message.
func isCallHelper(name string) bool {
	return name == helperCall || name == helperCallTimed || name == helperOwnConnection
}
