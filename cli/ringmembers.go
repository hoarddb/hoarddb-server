package cli

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/storage"
)

// A cluster member answers list for the slots it owns (cluster/wire/node_list.go:Node.ownedMask;
// show buckets reads every owner, BUG-0765). A dump that asked one member saw that member's share
// of the documents (BUG-0903). ringMemberSet is the CLI's answer: it connects to every member that
// can own a slot and pages each one in turn.
//
// Why each document is read exactly once: for one committed epoch the slot table is the same on
// every member, a slot of a database has exactly one owner (cluster/table.go:SlotTable.Owner, the
// first copy that is not down), and a member's scan covers exactly the slots the table gives it,
// or refuses (cluster/wire/readgate.go:ReadGate.AdmitMask refuses a held or forwarded slot; it
// never shrinks the mask). So the members' answers are disjoint and their union is every slot
// that has an owner, provided every member used the same epoch for every page. The set checks
// that: all members report one set of ownership inputs when it opens, and again when the run ends
// (checkUnchanged); a member's committed epoch only grows, so equal inputs at the start and the
// end mean no page was read under another slot table. A slot with no owner (every copy down) is
// refused before the run starts.
//
// The cost is O(members) connections and O(members) topology reads per run, and a loop over the
// 8192 slots per database in scope; nothing per bucket or per document is added on the server.

// ringReadMember is one member a run reads from.
type ringReadMember struct {
	id, addr string
	client   *ring.Client
	// entry is true for the member the operator dialled, whose client the caller closes.
	entry bool
}

// ringMemberSet is every data member that can own a slot, in member id order: the order a dump
// writes their shares in, so two dumps of a quiet cluster are equal record for record whichever
// member they were taken through.
type ringMemberSet struct {
	members []ringReadMember
	// ownership is what the set opened on: the epoch, every database's copies and every ranked
	// member's state. The end-of-run check refuses any of them moving.
	ownership ringDumpOwnership
	// voters and dataMembers are the cluster's committed voter count and its ranked data
	// members: a database of more than one copy needs three voters, and each copy a data member
	// (cluster/fsm.go, the RF_UNSUPPORTED rule), so restore checks a dump's copies against them
	// before its first create.
	voters, dataMembers int
}

// ringMemberDial is what a run needs to reach the other members: the open connection, the dial
// options it was made with (user, Login, trust) and the --member addresses.
type ringMemberDial struct {
	entry     *ring.Client
	options   ring.Options
	addresses map[string]string
	// verb is "dump" or "restore", for the texts.
	verb string
}

// ringMemberAddresses is the repeatable --member id=host:port flag.
type ringMemberAddresses map[string]string

func (m *ringMemberAddresses) String() string {
	pairs := make([]string, 0, len(*m))
	for id, addr := range *m {
		pairs = append(pairs, id+"="+addr)
	}
	sort.Strings(pairs)
	return strings.Join(pairs, ",")
}

// Set adds one member's client address.
func (m *ringMemberAddresses) Set(value string) error {
	id, addr, ok := strings.Cut(value, "=")
	if !ok || id == "" || addr == "" {
		return fmt.Errorf("--member takes <node id>=<host:port>, for example --member node2=db2.example:7433, and got %q", value)
	}
	if *m == nil {
		*m = ringMemberAddresses{}
	}
	(*m)[id] = addr
	return nil
}

// ringMemberFlagUsage is the help line of --member, shared by dump and restore.
const ringMemberFlagUsage = "the client address of a cluster member that publishes none, as <node id>=<host:port>; repeat for each such member (run 'nodes' to see the ids)"

// openRingMembers learns the members from the entry connection and connects to every one that
// can own a slot. scope names the databases the run reads (all it may see when empty); a slot of
// one of them whose every copy is down is refused here, because no member answers for it.
func openRingMembers(ctx context.Context, dial ringMemberDial, scope []string) (*ringMemberSet, error) {
	view, err := dial.entry.Topology(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("reading the cluster's members from %s: %w", dial.options.Addr, err)
	}
	self, err := dial.entry.DescribeNode(ctx)
	if err != nil {
		return nil, fmt.Errorf("asking %s which member it is: %w", dial.options.Addr, err)
	}
	set := &ringMemberSet{ownership: ringDumpOwnershipOf(view), voters: int(view.Voters), dataMembers: len(view.Members)}
	if err := checkMemberFlags(view, dial); err != nil {
		return nil, err
	}
	if err := checkEverySlotHasAnOwner(view, scope, dial.verb); err != nil {
		return nil, err
	}
	for _, member := range view.Members {
		if member.State == "down" {
			continue
		}
		if member.ID == self.NodeID {
			set.members = append(set.members, ringReadMember{id: member.ID, addr: dial.options.Addr, client: dial.entry, entry: true})
			continue
		}
		opened, err := dialRingMember(ctx, dial, member, view.Epoch)
		if err != nil {
			set.close()
			return nil, err
		}
		set.members = append(set.members, opened)
	}
	if len(set.members) == 0 {
		// A node that holds no cluster table at all answers for every slot itself.
		set.members = []ringReadMember{{id: self.NodeID, addr: dial.options.Addr, client: dial.entry, entry: true}}
	}
	return set, nil
}

// checkMemberFlags refuses a --member that names no data member, so a typing error is not
// silently ignored while the member it meant is refused for having no address.
func checkMemberFlags(view *ring.Topology, dial ringMemberDial) error {
	ids := make([]string, 0, len(view.Members))
	for _, member := range view.Members {
		ids = append(ids, member.ID)
	}
	return checkMemberAddresses(dial.addresses, ids)
}

// checkMemberAddresses refuses a --member that names no data member of the cluster.
func checkMemberAddresses(addresses map[string]string, ids []string) error {
	for id := range addresses {
		if !slices.Contains(ids, id) {
			return &RingError{Exit: ExitUsage, Message: fmt.Sprintf("--member names %q, which is not a data member of this cluster: its data members are %s. Run 'nodes' to see them, and give --member as <node id>=<host:port>",
				terminalSafeText(id), terminalSafeText(strings.Join(ids, ", ")))}
		}
	}
	return nil
}

// checkEverySlotHasAnOwner refuses a database in scope with a slot whose every copy is on a
// member that is down: its documents are readable through no member, so a file without them
// would look complete.
func checkEverySlotHasAnOwner(view *ring.Topology, scope []string, verb string) error {
	var down []string
	for _, member := range view.Members {
		if member.State == "down" {
			down = append(down, member.ID)
		}
	}
	if len(down) == 0 {
		return nil
	}
	var unreadable []string
	for _, database := range view.Databases {
		if len(scope) > 0 && !slices.Contains(scope, database.Name) {
			continue
		}
		for slot := range uint16(storage.SlotCount) {
			if _, owned := view.Owner(database.Name, slot); !owned {
				unreadable = append(unreadable, database.Name)
				break
			}
		}
	}
	return everySlotHasAnOwnerRefusal(down, unreadable, verb)
}

// everySlotHasAnOwnerRefusal is the text of the down-member refusal, shared by every run that
// reads the whole cluster (dump, restore, ingest).
func everySlotHasAnOwnerRefusal(down, unreadable []string, verb string) error {
	if len(unreadable) == 0 {
		return nil
	}
	quoted := make([]string, len(unreadable))
	for index, name := range unreadable {
		quoted[index] = fmt.Sprintf("%q", terminalSafeText(name))
	}
	downText := terminalSafeText(strings.Join(down, ", "))
	subject := "database " + quoted[0] + " has"
	if len(quoted) > 1 {
		subject = "databases " + strings.Join(quoted, ", ") + " have"
	}
	return &RingError{Exit: ExitUnavailable, Message: fmt.Sprintf(
		"%s data whose every copy is on a member that is down (%s), so no member can answer for it and the %s would leave it out. Start %s again, wait until 'nodes' shows it active, and run the %s again; or name only the other databases with --db",
		subject, downText, verb, downText, verb)}
}

// dialRingMember connects to one member with the entry's user, Login and trust, and checks that
// the server there is that member at the run's epoch.
func dialRingMember(ctx context.Context, dial ringMemberDial, member ring.Member, epoch int64) (ringReadMember, error) {
	addr, err := memberClientAddress(member.ID, member.Addr, dial.addresses, dial.verb)
	if err != nil {
		return ringReadMember{}, err
	}
	options := ringDumpMemberOptions(dial.options, addr)
	dialCtx, cancel := context.WithTimeout(ctx, ringDialTimeout)
	defer cancel()
	client, err := ring.Dial(dialCtx, options)
	if err != nil {
		return ringReadMember{}, memberDialRefusal(dial, member.ID, addr, err)
	}
	opened := ringReadMember{id: member.ID, addr: addr, client: client}
	if err := checkMemberIdentity(ctx, dial.verb, opened, epoch); err != nil {
		_ = client.Close()
		return ringReadMember{}, err
	}
	return opened, nil
}

// memberClientAddress picks the address a member is dialled at: the one --member gave, else the
// one it published, and refuses a member that published none.
func memberClientAddress(id, published string, addresses map[string]string, verb string) (string, error) {
	addr := published
	if given, named := addresses[id]; named {
		addr = given
	}
	if addr == "" {
		safeID := terminalSafeText(id)
		return "", &RingError{Exit: ExitUsage, Message: fmt.Sprintf(
			"member %s publishes no client address (its client listener is on a loopback or wildcard address and tcp.advertise is not set), so the %s cannot reach it, and the data it owns can be read only there. Name its client address on the command: --member %s=<host:port>, once for each such member; or set HOARDDB_TCP_ADVERTISE on %s and restart it",
			safeID, verb, safeID, safeID)}
	}
	return addr, nil
}

// presentedFingerprint finds the fingerprint a refused certificate carried in a dial error.
var presentedFingerprint = regexp.MustCompile(`SHA256:[0-9a-f]{64}`)

// memberDialRefusal words a member that could not be reached, verified or logged in to. The
// member owns slots no other member answers for, so the run stops; it never retries the member
// with weaker trust. The cause is worded by driverConnectText, which strips the driver's own
// prefix and rewrites its Go-API advice for a command line user, and a pin mismatch is found
// by the driver's type first: the driver's text ("presented X but Y is pinned") carries neither
// phrase the older client used.
func memberDialRefusal(dial ringMemberDial, id, addr string, err error) error {
	return wordMemberDialRefusal(dial.verb, dial.options.Insecure, id, addr, err)
}

// wordMemberDialRefusal is the one text of a refused member dial, shared by every run that reads
// the whole cluster.
func wordMemberDialRefusal(verb string, insecure bool, id, addr string, err error) error {
	cause := terminalSafeText(driverConnectText(err, addr))
	safeID, safeAddr := terminalSafeText(id), terminalSafeText(addr)
	var mismatch *trust.MismatchError
	if !insecure && errors.As(err, &mismatch) {
		presented := mismatch.Presented
		if presented == "" || presentedFingerprint.FindString(presented) == "" {
			presented = "a fingerprint you did not give"
		}
		return &RingError{Exit: ExitConnect, Err: err, Message: fmt.Sprintf(
			"member %s at %s presented a certificate that matches no -fingerprint given (it presented %s), and the %s never falls back to an unverified connection. Every member has its own certificate: pass -fingerprint once for each member, adding %s's (it prints it when it starts; check the one above against that line)",
			safeID, safeAddr, presented, verb, safeID)}
	}
	if !insecure && (strings.Contains(cause, "is not pinned") || strings.Contains(cause, "does not match")) {
		presented := presentedFingerprint.FindString(cause)
		if presented == "" {
			presented = "a fingerprint you did not give"
		}
		return &RingError{Exit: ExitConnect, Err: err, Message: fmt.Sprintf(
			"member %s at %s presented a certificate that matches no -fingerprint given (it presented %s), and the %s never falls back to an unverified connection. Every member has its own certificate: pass -fingerprint once for each member, adding %s's (it prints it when it starts; check the one above against that line)",
			safeID, safeAddr, presented, verb, safeID)}
	}
	exit := ringConnectExit(err)
	if exit == ExitAuth {
		return &RingError{Exit: exit, Err: err, Message: fmt.Sprintf(
			"member %s at %s refused the login: %s. The data that member owns can be read only there; check that the user exists on the cluster and that %s has finished joining ('nodes' shows it active), then run the %s again",
			safeID, safeAddr, cause, safeID, verb)}
	}
	return &RingError{Exit: exit, Err: err, Message: fmt.Sprintf(
		"cannot reach member %s at %s: %s. The data that member owns can be read only there, so the %s stopped. Check that %s is running and reachable from here (run 'nodes'); if it listens elsewhere, name it with --member %s=<host:port>; then run the %s again",
		safeID, safeAddr, cause, verb, safeID, safeID, verb)}
}

// checkMemberIdentity refuses a server that is not the member the table names, or that is at
// another epoch: an address reused by another member would read one share twice and another not
// at all.
func checkMemberIdentity(ctx context.Context, verb string, member ringReadMember, epoch int64) error {
	node, err := member.client.DescribeNode(ctx)
	if err != nil {
		return fmt.Errorf("asking member %s at %s which member it is: %w", member.id, member.addr, err)
	}
	if err := memberIdentityMismatch(verb, member.id, member.addr, node.NodeID); err != nil {
		return err
	}
	view, err := member.client.Topology(ctx, nil)
	if err != nil {
		return fmt.Errorf("reading the cluster's members from member %s at %s: %w", member.id, member.addr, err)
	}
	if view.Epoch != epoch {
		return membershipChangedError(verb, epoch, view.Epoch, member.id)
	}
	return nil
}

// memberIdentityMismatch is the refusal of an address that serves another member, shared by every
// run that reads the whole cluster.
func memberIdentityMismatch(verb, id, addr, found string) error {
	if found == id {
		return nil
	}
	return &RingError{Exit: ExitUsage, Message: fmt.Sprintf(
		"the server at %s is member %s, not %s, so the %s would read one member's data twice. Run 'nodes' to see each member's address, and correct --member %s=<host:port>",
		terminalSafeText(addr), terminalSafeText(found), terminalSafeText(id), verb, terminalSafeText(id))}
}

// membershipChangedError is the refusal of a run whose members are not all at one epoch: a slot
// that moved between two members' reads can be read twice or not at all.
func membershipChangedError(verb string, want, got int64, id string) error {
	return &RingError{Exit: ExitUnavailable, Message: fmt.Sprintf(
		"the cluster's membership changed while the %s ran (epoch %d at the start, %d on member %s), so a document whose owner moved could be read twice or not at all. Run the %s again when 'nodes' shows the same members on every node",
		verb, want, got, terminalSafeText(id), verb)}
}

// checkUnchanged asks every member for its view again and feeds the pair to the ownership seam:
// the same epoch, the same copies for every database in scope and the same state for every ranked
// member means every page of the run was read under one slot table. The state sequence is
// not compared: it moves on every committed command, including ones that move no owner.
func (s *ringMemberSet) checkUnchanged(ctx context.Context, verb string, scope []string) error {
	for _, member := range s.members {
		view, err := member.client.Topology(ctx, nil)
		if err != nil {
			return fmt.Errorf("reading the cluster's members from member %s again: %w", member.id, err)
		}
		if err := ringDumpOwnershipMoved(verb, scope, s.ownership, ringDumpOwnershipOf(view)); err != nil {
			return err
		}
	}
	return nil
}

// close closes the connections the set opened; the entry's is the caller's.
func (s *ringMemberSet) close() {
	for _, member := range s.members {
		if !member.entry {
			_ = member.client.Close()
		}
	}
}

// fanoutCursor is a cursor over the members: the index of the member being paged, two bytes,
// then that member's own cursor.
func encodeFanoutCursor(member int, inner []byte) []byte {
	cursor := binary.BigEndian.AppendUint16(nil, uint16(member))
	return append(cursor, inner...)
}

func decodeFanoutCursor(cursor []byte, members int) (int, []byte, error) {
	if len(cursor) == 0 {
		return 0, nil, nil
	}
	if len(cursor) < 2 {
		return 0, nil, errors.New("the cursor is shorter than its member index")
	}
	member := int(binary.BigEndian.Uint16(cursor))
	if member >= members {
		return 0, nil, fmt.Errorf("the cursor names member %d of %d", member, members)
	}
	return member, cursor[2:], nil
}

// fanoutPage pages one listing across the members in order: a member's pages, then the next
// member's from its start. page.Cursor is a fanout cursor. A member whose share is empty is
// stepped over in the same call, so a page with More set holds entries unless it is the hand-over
// to the next member.
func fanoutPage[P any, Q any](ctx context.Context, members int, page Q, cursor []byte, withCursor func(Q, []byte) Q,
	call func(context.Context, int, Q) (P, error),
	shape func(*P) (entries int, more bool, cursor *[]byte, moreFlag *bool)) (P, error) {
	var none P
	index, inner, err := decodeFanoutCursor(cursor, members)
	if err != nil {
		return none, fmt.Errorf("continuing a listing across the cluster's members: %w", err)
	}
	for {
		got, err := call(ctx, index, withCursor(page, inner))
		if err != nil {
			return none, err
		}
		entries, more, cursor, moreFlag := shape(&got)
		switch {
		case more:
			*cursor = encodeFanoutCursor(index, *cursor)
			return got, nil
		case index+1 == members:
			*cursor, *moreFlag = nil, false
			return got, nil
		case entries > 0:
			*cursor, *moreFlag = encodeFanoutCursor(index+1, nil), true
			return got, nil
		}
		index, inner = index+1, nil
	}
}

// ShowBuckets is one page of the buckets of database through the entry member. Every member
// answers show buckets for the whole database, reading each owner's declarations itself
// (cluster/wire/list_fanout.go), so asking each member and merging would list every bucket once
// per member.
func (s *ringMemberSet) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	return s.entryClient().ShowBuckets(ctx, database, page)
}

// ListDocuments is one page of a bucket's documents across every member, through a dump snapshot when
// snapshot is not all zeros.
func (s *ringMemberSet) ListDocuments(ctx context.Context, database, bucket string, snapshot [16]byte, page ring.PageRequest) (ring.EntryPage, error) {
	return fanoutPage(ctx, len(s.members), page, page.Cursor, func(p ring.PageRequest, cursor []byte) ring.PageRequest {
		p.Cursor = cursor
		return p
	}, func(ctx context.Context, member int, request ring.PageRequest) (ring.EntryPage, error) {
		return ringClientSource{client: s.members[member].client, snapshot: snapshot}.ListDocuments(ctx, database, bucket, request)
	}, func(p *ring.EntryPage) (int, bool, *[]byte, *bool) {
		return len(p.Entries), p.More, &p.Cursor, &p.More
	})
}

// entryClient is the connection the operator dialled: declarations and database rows are the
// cluster's and read the same on every member.
func (s *ringMemberSet) entryClient() *ring.Client {
	for _, member := range s.members {
		if member.entry {
			return member.client
		}
	}
	return s.members[0].client
}

// DescribeDatabase reads a database's row through the entry member.
func (s *ringMemberSet) DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error) {
	return s.entryClient().DescribeDatabase(ctx, database, page)
}

// DescribeBucket reads a declaration through the entry member, which fetches it from its owner.
func (s *ringMemberSet) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	return s.entryClient().DescribeBucket(ctx, database, bucket)
}

// ringFanoutSource is the dump's source over a member set: the listings fan out, the rest goes
// through the entry connection (a keyed store read is routed to its owner by the driver).
type ringFanoutSource struct {
	ringClientSource
	members *ringMemberSet
}

// ShowBuckets lists the database's buckets through the entry member.
func (s ringFanoutSource) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	return s.members.ShowBuckets(ctx, database, page)
}

// ListDocuments lists every member's documents of the bucket.
func (s ringFanoutSource) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	return s.members.ListDocuments(ctx, database, bucket, s.snapshot, page)
}

// Through reads through the session. The keyed reads and the session's own calls go to a data member,
// because only a data member holds a snapshot and the member the operator dialled can be a witness.
func (s ringFanoutSource) Through(id [16]byte) ringDumpSource {
	s.ringClientSource = ringClientSource{client: s.members.entryClient(), snapshot: id}
	return s
}

// OpenSnapshot opens the session through a data member, which then holds a snapshot itself.
func (s ringFanoutSource) OpenSnapshot(ctx context.Context, databases []string) (dumpSnapshot, error) {
	return openDriverSnapshot(ctx, s.members.entryClient(), databases)
}

// KeepSnapshot sends the keepalive through the member that opened the session.
func (s ringFanoutSource) KeepSnapshot(ctx context.Context, id [16]byte) error {
	return keepDriverSnapshot(ctx, s.members.entryClient(), id)
}

// CloseSnapshot ends the session through the member that opened it.
func (s ringFanoutSource) CloseSnapshot(ctx context.Context, id [16]byte) error {
	return closeDriverSnapshot(ctx, s.members.entryClient(), id)
}

// DescribeServers asks every member which member it is and what release it runs, in member id
// order: the source record names each server the file was read from.
func (s ringFanoutSource) DescribeServers(ctx context.Context) ([]dumpServer, int32, error) {
	var clusterVersion int32
	servers := make([]dumpServer, 0, len(s.members.members))
	for _, member := range s.members.members {
		node, err := member.client.DescribeNode(ctx)
		if err != nil {
			return nil, 0, fmt.Errorf("asking member %s which release it runs: %w", member.id, err)
		}
		servers = append(servers, dumpServer{ID: node.NodeID, Version: node.Version})
		clusterVersion = max(clusterVersion, node.ClusterVersion)
	}
	return servers, clusterVersion, nil
}

// checkCopies refuses, before anything is created, a database of the dump the target cannot hold
// at its number of copies; the create would be refused RF_UNSUPPORTED after the databases before
// it in the file were already made.
func (s *ringMemberSet) checkCopies(dumpName string, copies int32) error {
	return checkCopiesAgainst(s.voters, s.dataMembers, dumpName, copies)
}

// checkCopiesAgainst is the copies refusal, shared by every run that creates a dump's databases.
func checkCopiesAgainst(voters, dataMembers int, dumpName string, copies int32) error {
	if copies <= 1 || (voters >= 3 && int(copies) <= dataMembers) {
		return nil
	}
	return restoreRefusal("Database %q in the dump has %d copies, and this cluster cannot hold them: it has %s and %s, and more than one copy needs at least 3 voters and one data member per copy. Nothing was written. Restore into a cluster with enough members (join them before the restore), or restore the other databases one at a time: hoarddb restore <file> --db <name>",
		terminalSafeText(dumpName), copies, countNoun(voters, "voter"), countNoun(dataMembers, "data member"))
}

// countNoun is "1 voter" or "3 voters".
func countNoun(count int, noun string) string {
	if count == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", count, noun)
}
