package cluster

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// stateVersion is the "v" field every ClusterState document carries.
const stateVersion = 1

// seedBitmapBytes is the body of one SeedBitmap: 8192 bits. It repeats
// machine.BitmapBytes because cluster/machine imports this package.
const seedBitmapBytes = 1024

// MaxClientAddrBytes bounds Member.ClientAddr: the TOPOLOGY members blob carries it behind a
// length, and a row longer than the blob takes would make every TOPOLOGY reply refused.
const MaxClientAddrBytes = 256

// MaxMemberTextBytes bounds a member id and data address, the same 256 bytes the TOPOLOGY members blob
// reads them with: a longer committed row would make every TOPOLOGY reply unencodable.
const MaxMemberTextBytes = 256

// ClusterState is the one replicated document of the cluster: who is a
// member, which databases exist, the settings and the user table. It holds no
// bucket declaration: a declaration is a document in the ring, so this state
// does not grow with the number of buckets.
type ClusterState struct {
	// ClusterVersion is the committed cluster version: the level of the vocabulary every member
	// writes to the others. BOOTSTRAP sets it to the bootstrapping build's highest level and only
	// SET_CLUSTER_VERSION moves it. It is 0 only before the bootstrap.
	ClusterVersion uint8
	// ClusterID is minted by the first bootstrap.
	ClusterID [16]byte
	Epoch     int64
	StateSeq  int64
	// NextDatabaseID is the committed allocator; database ids are never reused.
	NextDatabaseID int64
	// Voters is written only by SET_VOTERS.
	Voters      []string
	Members     []Member
	Databases   []Database
	SeedBitmaps []SeedBitmap
	Settings    Settings
	// PriorStopBoundMs is the largest stop bound (step_down_ms + heartbeat_ms, in milliseconds)
	// that was in force before the latest lowering of it, 0 when none is remembered, and
	// PriorStopBoundSeq is the state_seq of that lowering. A lease is as long as the step_down_ms
	// its holder had applied when it accepted the grant, so a node that is handed only this state
	// (a restart, a restored snapshot) needs the larger value to wait out leases granted under it
	// (BUG-0814). Nothing here is a time: the restored node counts the window on its own clock.
	PriorStopBoundMs  int64
	PriorStopBoundSeq int64
	// Users is the user table, sorted by name. clone shares it: only a user command replaces it,
	// with a new slice, so a non-user command never copies it.
	Users []UserRow
	// PepperKID names the cluster pepper every row's hash was made with: empty until
	// USER_BOOTSTRAP sets it from its row, never changed after.
	PepperKID string
	// UserDropSeq is the state_seq of the last committed USER_DROP, 0 before any. Only USER_DROP
	// moves it, so it only rises; USER_CREATE carries the value its proposer read and is refused
	// when a drop committed since, so a retried create never re-creates a dropped account.
	UserDropSeq int64
	// UserRequests are the request ids of the last authrules.RequestListSize applied user
	// commands, oldest first, each with the state_seq that applied it. Shared by clone like Users.
	UserRequests []UserRequest
	// Genesis is the genesis record BOOTSTRAP committed, in the canonical bytes the anchor signed,
	// and GenesisSig is the anchor's signature over it. Both are set once and never changed. Empty
	// only in a state no BOOTSTRAP built.
	Genesis    []byte
	GenesisSig []byte
	// Ledger is every change to the members' keys and to the voters since the genesis record, in
	// committed order, each with the signatures that authorised it. With Genesis it is what a
	// joiner replays (TrustLedger). It grows by one entry per admission, voter change or removal,
	// never per bucket. Shared by clone like Users: an applier appends to a copy.
	Ledger []LedgerEntry
}

// Member is one row of ClusterState.members.
type Member struct {
	ID          string
	Incarnation int64
	DataAddr    string
	// ClientAddr is where drivers connect to this member; empty means DataAddr.
	ClientAddr string
	State      MemberState
	// Suffrage mirrors the Raft configuration ("voter" or "nonvoter"); RING_TOPOLOGY reads it
	// as the voter flag, so SET_VOTERS and BOOTSTRAP must keep it true.
	Suffrage    string
	Witness     bool
	JoinedEpoch int64
	// DownSinceEpoch is the epoch of the commit that took the member down, 0 while it is not down
	// (FeatureHoldFacts). A row at 0 is read on the safe side: the down member may be owed.
	DownSinceEpoch int64
	// LiveSinceEpoch is the epoch of the commit that last made the member an owner candidate: its
	// first activation, its return from down, or the activation of a replaced identity. A row at
	// 0 is read on the safe side: the live member is no witness.
	LiveSinceEpoch int64
	// JoinedStateSeq is the state_seq of the commit that registered this identity (REGISTER_MEMBER,
	// BOOTSTRAP, or the joining commit of a replace). A join retried after a lost reply is answered
	// from it, so the same position comes back across a leader change.
	JoinedStateSeq int64
	// PublicKey is the member's own ed25519 key: the key a peer's connection must have
	// authenticated with to speak as this member. BOOTSTRAP and every admission set it; it is
	// empty only in a state built by hand, and a member with no committed key can open no
	// connection.
	PublicKey []byte
}

// DriverAddr is the address a driver connects to: the client address the member published, or
// empty when it published none. It never falls back to the data address, which is the internode
// listener and does not speak the driver protocol; a caller skips a member with no driver address.
func (m Member) DriverAddr() string { return m.ClientAddr }

// Database is one row of ClusterState.databases.
type Database struct {
	Name          string
	ID            int64
	RF            int32
	SchemaVersion int64
	Storage       byte // StorageDisk or StorageMemory; fixed at create
	// Durability is DurabilityDurable or DurabilityBuffered; set at create, and a buffered row can
	// only become durable.
	Durability byte
}

const (
	// DurabilityDurable is the default: every acknowledged write is on the fsynced log.
	DurabilityDurable byte = 0
	// DurabilityBuffered acknowledges before the log fsync; a database of one copy only.
	DurabilityBuffered byte = 1
	// DurabilityWordDurable is the word a developer writes and the wire carries for DurabilityDurable.
	DurabilityWordDurable = "durable"
	// DurabilityWordBuffered is the word a developer writes and the wire carries for DurabilityBuffered.
	DurabilityWordBuffered = "buffered"
)

// DurabilityWord is "durable" or "buffered".
func (d Database) DurabilityWord() string {
	if d.Durability == DurabilityBuffered {
		return DurabilityWordBuffered
	}
	return DurabilityWordDurable
}

// durabilityWord pairs a durability word with its byte.
type durabilityWord struct {
	word       string
	durability byte
}

// durabilityWordTable is every word ParseDurabilityWord accepts. It is the only place a word is
// added, and the vocabulary golden records it, so a new word cannot ship without a StateLevel bump.
func durabilityWordTable() []durabilityWord {
	return []durabilityWord{{DurabilityWordDurable, DurabilityDurable}, {DurabilityWordBuffered, DurabilityBuffered}}
}

// ParseDurabilityWord returns the byte for "durable" or "buffered"; any other word is an
// INVALID_ARGUMENT error.
func ParseDurabilityWord(word string) (byte, error) {
	for _, accepted := range durabilityWordTable() {
		if accepted.word == word {
			return accepted.durability, nil
		}
	}
	return 0, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("create_database: durability is %q and a durability is durable or buffered. Leave durability out for durable.", word)}
}

const (
	// StorageDisk is the default: the database lives in the durable store behind the fsynced log.
	StorageDisk byte = 0
	// StorageMemory keeps the database's documents in the node's volatile store.
	StorageMemory byte = 1
	// StorageWordDisk is the word a developer writes and the wire carries for StorageDisk.
	StorageWordDisk = "disk"
	// StorageWordMemory is the word a developer writes and the wire carries for StorageMemory.
	StorageWordMemory = "memory"
)

// StorageWord is "disk" or "memory".
func (d Database) StorageWord() string {
	if d.Storage == StorageMemory {
		return StorageWordMemory
	}
	return StorageWordDisk
}

// storageWord pairs a storage word with its byte.
type storageWord struct {
	word    string
	storage byte
}

// storageWordTable is every word ParseStorageWord accepts. It is the only place a word is added,
// and the vocabulary golden records it, so a new word cannot ship without a StateLevel bump.
func storageWordTable() []storageWord {
	return []storageWord{{StorageWordDisk, StorageDisk}, {StorageWordMemory, StorageMemory}}
}

// ParseStorageWord returns the byte for "disk" or "memory"; any other word is an INVALID_ARGUMENT error.
func ParseStorageWord(word string) (byte, error) {
	for _, accepted := range storageWordTable() {
		if accepted.word == word {
			return accepted.storage, nil
		}
	}
	return 0, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("storage %q is not a kind. Use storage: disk or storage: memory", word)}
}

// SeedBitmap is one (node, database) row of ClusterState.seed_bitmaps. Bit s
// of Bits means "(s, db) is ready"; Bits is always 1024 bytes.
type SeedBitmap struct {
	Node string
	DBID int64
	Bits []byte
}

// Settings is the committed timing configuration, named and measured like the
// cluster.* configuration keys.
type Settings struct {
	StaleReads      bool
	HeartbeatMs     int64
	StepDownMs      int64
	FailoverMs      int64
	DeadMs          int64
	ProbeIntervalMs int64
	ProbeTimeoutMs  int64
	ProbeFailures   int32
}

// StopBound is step_down_ms + heartbeat_ms: how long a lease granted under these settings can
// still run after its grant. The failover barrier waits it, and ClusterState.PriorStopBoundMs
// is a value of it.
func (s Settings) StopBound() time.Duration {
	return time.Duration(s.StepDownMs+s.HeartbeatMs) * time.Millisecond
}

// noteStopBound keeps the history behind PriorStopBoundMs after a command changed the settings
// of a state whose stop bound was before. A lowering remembers the larger bound, with the
// state_seq the command is about to take; a later change that leaves the bound at or above the
// remembered one clears it, because every lease granted under the old value is then covered by
// the bound in force. Nothing here reads a clock: the state machine must give every node the
// same bytes, and a window cannot be counted in log positions.
func (s *ClusterState) noteStopBound(before time.Duration) {
	after := s.Settings.StopBound()
	if after < before {
		s.PriorStopBoundMs = max(s.PriorStopBoundMs, before.Milliseconds())
		s.PriorStopBoundSeq = s.StateSeq + 1
	}
	if s.PriorStopBoundMs <= after.Milliseconds() {
		s.PriorStopBoundMs, s.PriorStopBoundSeq = 0, 0
	}
}

// checkStopBoundHistory refuses a history no command writes: a bound with no lowering behind it,
// a lowering that is not a committed state_seq, or a negative bound. The encoder and the decoder
// hold the same rule.
func checkStopBoundHistory(boundMs, seq, stateSeq int64) error {
	if boundMs < 0 {
		return stateRefusal("cluster state prior_stop_bound_ms %d is negative: it is a number of milliseconds, 0 for none", boundMs)
	}
	if (boundMs == 0) != (seq == 0) || seq < 0 || seq > stateSeq {
		return stateRefusal("cluster state prior_stop_bound_seq %d does not match prior_stop_bound_ms %d at state_seq %d: both are 0, or the seq is the state_seq (1 to %d) of the command that lowered the bound", seq, boundMs, stateSeq, stateSeq)
	}
	return nil
}

func stateRefusal(format string, args ...any) error {
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(format, args...)}
}

// buildDifference marks a refusal that says the bytes were written by another build and not
// damaged: a field, a version or a value this build does not know. phrase finishes the sentence
// "the snapshot ..." in text 2.
type buildDifference struct {
	phrase string
	err    error
}

func (e *buildDifference) Error() string { return e.err.Error() }
func (e *buildDifference) Unwrap() error { return e.err }

// differs wraps a refusal as a build difference.
func differs(err error, phraseFormat string, args ...any) error {
	return &buildDifference{phrase: fmt.Sprintf(phraseFormat, args...), err: err}
}

func compareBitmaps(a, b SeedBitmap) int {
	if c := cmp.Compare(a.Node, b.Node); c != 0 {
		return c
	}
	return cmp.Compare(a.DBID, b.DBID)
}

// EncodeClusterState writes the canonical document: one fixed field order,
// every array sorted (members and voters by id, databases by name, bitmaps by
// node then database id), so one logical state is one byte string. It refuses
// a duplicate row, a member state outside the six, a removed member in a cluster whose version
// does not carry that state, and a bitmap that is not 1024 bytes, with INVALID_ARGUMENT.
func EncodeClusterState(st ClusterState) ([]byte, error) {
	// The decoder of every build refuses 0, so a state no BOOTSTRAP has set is not written: a
	// snapshot of it would stop every node that restores it.
	if st.ClusterVersion == 0 {
		return nil, stateRefusal("cluster state field \"cluster_version\" is 0: a state is written only after BOOTSTRAP has set its cluster version (1 to 255)")
	}
	sorted := st
	sorted.Voters = slices.Clone(st.Voters)
	sorted.Members = slices.Clone(st.Members)
	sorted.Databases = slices.Clone(st.Databases)
	sorted.SeedBitmaps = slices.Clone(st.SeedBitmaps)
	slices.Sort(sorted.Voters)
	slices.SortFunc(sorted.Members, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(sorted.Databases, func(a, b Database) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(sorted.SeedBitmaps, compareBitmaps)

	for i := 1; i < len(sorted.Voters); i++ {
		if sorted.Voters[i] == sorted.Voters[i-1] {
			return nil, stateRefusal("voter %q appears twice in the cluster state: list each voter once", sorted.Voters[i])
		}
	}
	for i, m := range sorted.Members {
		if i > 0 && m.ID == sorted.Members[i-1].ID {
			return nil, stateRefusal("member %q appears twice in the cluster state: a member id is unique", m.ID)
		}
		if _, err := DecodeMemberState(byte(m.State)); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.ID, err)
		}
		// The writer's half of the version gate: a state an older build could be handed never
		// holds a member state that build cannot decode.
		if err := memberStateNeedsVersion(m.State, st.ClusterVersion); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.ID, err)
		}
		if err := checkMemberRow(m); err != nil {
			return nil, err
		}
	}
	for i := 1; i < len(sorted.Databases); i++ {
		if sorted.Databases[i].Name == sorted.Databases[i-1].Name {
			return nil, stateRefusal("database %q appears twice in the cluster state: a database name is unique", sorted.Databases[i].Name)
		}
	}
	users, err := canonicalUsers(st)
	if err != nil {
		return nil, err
	}
	sorted.Users = users
	if err := checkStopBoundHistory(st.PriorStopBoundMs, st.PriorStopBoundSeq, st.StateSeq); err != nil {
		return nil, err
	}
	for i, b := range sorted.SeedBitmaps {
		if len(b.Bits) != seedBitmapBytes {
			return nil, stateRefusal("seed bitmap for node %q database %d is %d bytes, want %d (8192 bits)", b.Node, b.DBID, len(b.Bits), seedBitmapBytes)
		}
		if i > 0 && compareBitmaps(b, sorted.SeedBitmaps[i-1]) == 0 {
			return nil, stateRefusal("seed bitmap for node %q database %d appears twice in the cluster state", b.Node, b.DBID)
		}
	}
	at := snapshotVocabularyOf(sorted.ClusterVersion)
	raw := encodeClusterStateWriting(sorted, at)
	if at.refused != nil {
		return nil, at.refused
	}
	return raw, nil
}

// checkMemberRow refuses a row the wire or the voter flag could not carry: an id or data address over
// MaxMemberTextBytes, a client address over MaxClientAddrBytes, or a suffrage that is not one of the
// two words SET_VOTERS writes. Encode and decode both call it, so the bytes of a state have one spelling.
func checkMemberRow(m Member) error {
	switch {
	case len(m.ID) > MaxMemberTextBytes:
		return stateRefusal("member id %q is %d bytes and at most %d are kept", m.ID[:32]+"...", len(m.ID), MaxMemberTextBytes)
	case len(m.DataAddr) > MaxMemberTextBytes:
		return stateRefusal("member %q has a data address of %d bytes and at most %d are kept (a host name of at most %d characters, a colon and the port)", m.ID, len(m.DataAddr), MaxMemberTextBytes, MaxMemberTextBytes-6)
	case len(m.ClientAddr) > MaxClientAddrBytes:
		return stateRefusal("member %q has a client address of %d bytes and at most %d are kept (a host name of at most %d characters, a colon and the port)", m.ID, len(m.ClientAddr), MaxClientAddrBytes, MaxClientAddrBytes-6)
	case m.Suffrage != "voter" && m.Suffrage != "nonvoter":
		return stateRefusal("member %q has suffrage %q: it is \"voter\" or \"nonvoter\", the words SET_VOTERS writes", m.ID, m.Suffrage)
	case len(m.PublicKey) != 0 && len(m.PublicKey) != trustKeyBytes:
		return stateRefusal("member %q has a public key of %d bytes: a node key is an ed25519 key of %d bytes", m.ID, len(m.PublicKey), trustKeyBytes)
	}
	return nil
}

// snapshotVocabulary is what a snapshot encode knows of the build's vocabulary table: the snapshot
// paths the state's cluster version does not carry, and the first field that holds a value at one of
// them anyway. A nil vocabulary writes every field: it is the raw writer of
// encodeClusterStateInGivenOrder, which tests use to build bytes the canonical encoder never writes.
type snapshotVocabulary struct {
	version uint8
	table   map[string]Feature
	refused error
}

// snapshotPathPrefix starts every snapshot path of the table (cluster/testdata/state-vocabulary.txt).
const snapshotPathPrefix = "snapshot."

// snapshotVocabularyOf returns the snapshot paths version does not carry: every snapshot item of the
// table whose level is above it. The table is empty in v1.3, so this build's encoder reads every
// path, and a test is the only caller that sees a row here.
func snapshotVocabularyOf(version uint8) *snapshotVocabulary {
	at := &snapshotVocabulary{version: version, table: map[string]Feature{}}
	for item, feature := range vocabularyLevels {
		if feature.Level > version && strings.HasPrefix(item.Path, snapshotPathPrefix) {
			at.table[item.Path] = feature
		}
	}
	return at
}

// gated reports whether path is a field the state's cluster version does not carry, and the item to
// name when the state holds a value there anyway.
func (at *snapshotVocabulary) gated(path string) (Feature, bool) {
	if at == nil {
		return Feature{}, false
	}
	feature, below := at.table[path]
	return feature, below
}

// refuse records the refusal of a field the version does not carry that holds a value: dropping it
// would lose data the state holds, and writing it would hand an older build a field it cannot read.
func (at *snapshotVocabulary) refuse(feature Feature) {
	if at.refused == nil {
		at.refused = RequireFeature(at.version, feature)
	}
}

// lastSegment is the document key a snapshot path names: "incarnation" for
// "snapshot.members[].incarnation". Deriving the key from the path keeps the two from disagreeing.
func lastSegment(path string) string {
	return path[strings.LastIndexByte(path, '.')+1:]
}

// The appendGated helpers write one field of the snapshot unless the state's cluster version does
// not carry its path: such a field is left out of the document when it holds its Go zero value and
// refused otherwise, so a snapshot never carries a field its own decoder at that version would
// refuse. They take the buffer they append to, so they write a top-level field, a settings field, a
// member row, a database row and a bitmap row alike.
func appendGatedInt64(out []byte, at *snapshotVocabulary, path string, value int64) []byte {
	if feature, below := at.gated(path); below {
		if value != 0 {
			at.refuse(feature)
		}
		return out
	}
	return bsoncore.AppendInt64Element(out, lastSegment(path), value)
}

func appendGatedInt32(out []byte, at *snapshotVocabulary, path string, value int32) []byte {
	if feature, below := at.gated(path); below {
		if value != 0 {
			at.refuse(feature)
		}
		return out
	}
	return bsoncore.AppendInt32Element(out, lastSegment(path), value)
}

func appendGatedBool(out []byte, at *snapshotVocabulary, path string, value bool) []byte {
	if feature, below := at.gated(path); below {
		if value {
			at.refuse(feature)
		}
		return out
	}
	return bsoncore.AppendBooleanElement(out, lastSegment(path), value)
}

func appendGatedString(out []byte, at *snapshotVocabulary, path, value string) []byte {
	if feature, below := at.gated(path); below {
		if value != "" {
			at.refuse(feature)
		}
		return out
	}
	return bsoncore.AppendStringElement(out, lastSegment(path), value)
}

func appendGatedBinary(out []byte, at *snapshotVocabulary, path string, value []byte) []byte {
	if feature, below := at.gated(path); below {
		if len(value) != 0 {
			at.refuse(feature)
		}
		return out
	}
	return bsoncore.AppendBinaryElement(out, lastSegment(path), bsontype.BinaryGeneric, value)
}

// encodeClusterStateInGivenOrder writes the arrays in the order given,
// without sorting or checking, and writes every field it knows. Only
// tests and the canonical encoder write a state this way; tests use it to
// build bytes the canonical encoder would never write.
func encodeClusterStateInGivenOrder(st ClusterState) []byte {
	return encodeClusterStateWriting(st, nil)
}

// encodeClusterStateWriting is encodeClusterStateInGivenOrder with the snapshot vocabulary at: a
// field the state's cluster version does not carry is left out, and one that holds a value there is
// recorded in at and left out too, so the state's bytes are never handed to an older build.
func encodeClusterStateWriting(st ClusterState, at *snapshotVocabulary) []byte {
	var body []byte
	body = bsoncore.AppendInt32Element(body, "v", stateVersion)
	// Second, directly after v: a reader of a later build's snapshot finds it before any field it
	// may not know, so the open check can name the version.
	body = bsoncore.AppendInt32Element(body, "cluster_version", int32(st.ClusterVersion))
	body = appendGatedBinary(body, at, "snapshot.cluster_id", st.ClusterID[:])
	body = appendGatedInt64(body, at, "snapshot.epoch", st.Epoch)
	body = appendGatedInt64(body, at, "snapshot.state_seq", st.StateSeq)
	body = appendGatedInt64(body, at, "snapshot.next_database_id", st.NextDatabaseID)

	// The arrays (voters, members, databases, seed_bitmaps) and the settings document are containers:
	// a row names a field inside one, so the rule covers their fields and not the containers
	// themselves.
	voters := make([][]byte, len(st.Voters))
	for i, id := range st.Voters {
		voters[i] = bsoncore.AppendStringElement(nil, strconv.Itoa(i), id)
	}
	body = bsoncore.AppendArrayElement(body, "voters", bsoncore.BuildDocument(nil, bytes.Join(voters, nil)))

	members := make([][]byte, len(st.Members))
	for i, m := range st.Members {
		var row []byte
		row = appendGatedString(row, at, "snapshot.members[].id", m.ID)
		row = appendGatedInt64(row, at, "snapshot.members[].incarnation", m.Incarnation)
		row = appendGatedString(row, at, "snapshot.members[].data_addr", m.DataAddr)
		if m.ClientAddr != "" {
			// Written only when set: a cluster that publishes none pays nothing for the field.
			row = appendGatedString(row, at, "snapshot.members[].client_addr", m.ClientAddr)
		}
		row = appendGatedString(row, at, "snapshot.members[].state", m.State.String())
		row = appendGatedString(row, at, "snapshot.members[].suffrage", m.Suffrage)
		row = appendGatedBool(row, at, "snapshot.members[].witness", m.Witness)
		row = appendGatedInt64(row, at, "snapshot.members[].joined_epoch", m.JoinedEpoch)
		row = appendGatedInt64(row, at, "snapshot.members[].joined_state_seq", m.JoinedStateSeq)
		row = appendGatedInt64(row, at, "snapshot.members[].down_since_epoch", m.DownSinceEpoch)
		row = appendGatedInt64(row, at, "snapshot.members[].live_since_epoch", m.LiveSinceEpoch)
		if len(m.PublicKey) != 0 {
			// Written only when set, like client_addr: every row a command writes has one.
			row = appendGatedBinary(row, at, "snapshot.members[].public_key", m.PublicKey)
		}
		members[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bsoncore.BuildDocument(nil, row))
	}
	body = bsoncore.AppendArrayElement(body, "members", bsoncore.BuildDocument(nil, bytes.Join(members, nil)))

	databases := make([][]byte, len(st.Databases))
	for i, d := range st.Databases {
		var row []byte
		row = appendGatedString(row, at, "snapshot.databases[].name", d.Name)
		row = appendGatedInt64(row, at, "snapshot.databases[].id", d.ID)
		row = appendGatedInt32(row, at, "snapshot.databases[].rf", d.RF)
		row = appendGatedInt64(row, at, "snapshot.databases[].schema_version", d.SchemaVersion)
		// The word, not the byte, is the field: a row's Go zero is StorageDisk, which the decoder
		// also reads from an absent element, so the zero is written as its word and omitted below.
		if feature, below := at.gated("snapshot.databases[].storage"); below {
			if d.Storage != StorageDisk {
				at.refuse(feature)
			}
		} else {
			row = bsoncore.AppendStringElement(row, "storage", d.StorageWord())
		}
		// Written only for a buffered row, so a state with no buffered database is the bytes of the
		// level before: a durable row is the decoder's default for an absent element.
		if d.Durability != DurabilityDurable {
			if feature, below := at.gated("snapshot.databases[].durability"); below {
				at.refuse(feature)
			} else {
				row = bsoncore.AppendStringElement(row, "durability", d.DurabilityWord())
			}
		}
		databases[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bsoncore.BuildDocument(nil, row))
	}
	body = bsoncore.AppendArrayElement(body, "databases", bsoncore.BuildDocument(nil, bytes.Join(databases, nil)))

	bitmaps := make([][]byte, len(st.SeedBitmaps))
	for i, b := range st.SeedBitmaps {
		var row []byte
		row = appendGatedString(row, at, "snapshot.seed_bitmaps[].node", b.Node)
		row = appendGatedInt64(row, at, "snapshot.seed_bitmaps[].db_id", b.DBID)
		row = appendGatedBinary(row, at, "snapshot.seed_bitmaps[].bits", b.Bits)
		bitmaps[i] = bsoncore.AppendDocumentElement(nil, strconv.Itoa(i), bsoncore.BuildDocument(nil, row))
	}
	body = bsoncore.AppendArrayElement(body, "seed_bitmaps", bsoncore.BuildDocument(nil, bytes.Join(bitmaps, nil)))

	s := st.Settings
	var settings []byte
	settings = appendGatedBool(settings, at, "snapshot.settings.stale_reads", s.StaleReads)
	settings = appendGatedInt64(settings, at, "snapshot.settings.heartbeat_ms", s.HeartbeatMs)
	settings = appendGatedInt64(settings, at, "snapshot.settings.step_down_ms", s.StepDownMs)
	settings = appendGatedInt64(settings, at, "snapshot.settings.failover_ms", s.FailoverMs)
	settings = appendGatedInt64(settings, at, "snapshot.settings.dead_ms", s.DeadMs)
	settings = appendGatedInt64(settings, at, "snapshot.settings.probe_interval_ms", s.ProbeIntervalMs)
	settings = appendGatedInt64(settings, at, "snapshot.settings.probe_timeout_ms", s.ProbeTimeoutMs)
	settings = appendGatedInt32(settings, at, "snapshot.settings.probe_failures", s.ProbeFailures)
	body = bsoncore.AppendDocumentElement(body, "settings", bsoncore.BuildDocument(nil, settings))
	body = appendGatedInt64(body, at, "snapshot.prior_stop_bound_ms", st.PriorStopBoundMs)
	body = appendGatedInt64(body, at, "snapshot.prior_stop_bound_seq", st.PriorStopBoundSeq)
	body = appendUsers(body, st.Users, st.PepperKID, st.UserDropSeq, st.UserRequests)
	if len(st.Genesis) != 0 {
		// The trust chain, written together or not at all: a state BOOTSTRAP built always has it.
		body = bsoncore.AppendBinaryElement(body, "genesis", bsontype.BinaryGeneric, st.Genesis)
		body = bsoncore.AppendBinaryElement(body, "genesis_sig", bsontype.BinaryGeneric, st.GenesisSig)
		body = bsoncore.AppendArrayElement(body, "ledger", appendLedgerEntries(st.Ledger))
	}

	return bsoncore.BuildDocument(nil, body)
}

// stateFields reads the elements of one document strictly: each expected key
// once, in order, and nothing else.
type stateFields struct {
	where string
	elems []bsoncore.Element
	pos   int
	// snapshotPath and version judge a field the table places above the document's cluster version: a
	// reader built with them (newSnapshotFields) leaves such a field at its Go zero when it is absent
	// and refuses it when the document carries it. A reader with an empty path (the trust chain, the
	// user rows, a document that is not the state) reads every field it knows.
	snapshotPath string
	version      uint8
}

func newStateFields(where string, doc bsoncore.Document) (*stateFields, error) {
	if err := doc.Validate(); err != nil {
		return nil, stateRefusal("%s is not a valid BSON document (%v): it must be written by EncodeClusterState", where, err)
	}
	elems, err := doc.Elements()
	if err != nil {
		return nil, stateRefusal("%s cannot be read (%v): it must be written by EncodeClusterState", where, err)
	}
	return &stateFields{where: where, elems: elems}, nil
}

// newSnapshotFields is newStateFields for a document whose own cluster version decides which fields
// it carries: pathPrefix is its snapshot path ("snapshot." at the top level, "snapshot.members[]."
// in a member row), so a gated field names its item without the reader repeating its family at every
// call.
func newSnapshotFields(where string, doc bsoncore.Document, pathPrefix string, version uint8) (*stateFields, error) {
	f, err := newStateFields(where, doc)
	if err != nil {
		return nil, err
	}
	f.snapshotPath, f.version = pathPrefix, version
	return f, nil
}

// gated reports the item the table places at the element key of this document's snapshot path, and
// whether the document's cluster version carries it.
func (f *stateFields) gated(key string) (Feature, bool) {
	if f.snapshotPath == "" {
		return Feature{}, true
	}
	feature, listed := vocabularyLevels[vocabularyItem{Path: f.snapshotPath + key}]
	return feature, !listed || feature.Level <= f.version
}

// atNext reports whether the next element of the document is key.
func (f *stateFields) atNext(key string) bool {
	return f.pos < len(f.elems) && f.elems[f.pos].Key() == key
}

// The gated accessors read a field the document's cluster version may not carry: a version that
// carries the item requires the element exactly as the plain accessor does; one that does not leaves
// the field at its Go zero, and a document that carries the element anyway is tolerated when it
// holds that zero and refused by the item's name when it holds anything else. Absent and zero are
// the same state, which is what makes the encoder's omission round-trip exactly, and the zero
// tolerance is what lets one member row carry a zero the next one omits. A carried field that is
// absent is still refused by the plain accessor, so a truncated snapshot stops the reader instead of
// restoring a zero.
func (f *stateFields) gatedInt64(key string) (int64, error) {
	feature, carried := f.gated(key)
	if !carried && !f.atNext(key) {
		return 0, nil
	}
	n, err := f.int64(key)
	if err != nil || carried || n == 0 {
		return n, err
	}
	return 0, RequireFeature(f.version, feature)
}

func (f *stateFields) gatedInt32(key string) (int32, error) {
	feature, carried := f.gated(key)
	if !carried && !f.atNext(key) {
		return 0, nil
	}
	n, err := f.int32(key)
	if err != nil || carried || n == 0 {
		return n, err
	}
	return 0, RequireFeature(f.version, feature)
}

func (f *stateFields) gatedBool(key string) (bool, error) {
	feature, carried := f.gated(key)
	if !carried && !f.atNext(key) {
		return false, nil
	}
	b, err := f.boolean(key)
	if err != nil || carried || !b {
		return b, err
	}
	return false, RequireFeature(f.version, feature)
}

// gatedStr reads a string field and reports whether the document carried a value there: a string the
// version does not carry and the document does not hold leaves the caller with the empty string,
// which some readers (a member's state word) must tell apart from a word the document carried.
func (f *stateFields) gatedStr(key string) (string, bool, error) {
	feature, carried := f.gated(key)
	if !carried && !f.atNext(key) {
		return "", false, nil
	}
	text, err := f.str(key)
	if err != nil {
		return "", false, err
	}
	if carried {
		return text, true, nil
	}
	if text != "" {
		return "", false, RequireFeature(f.version, feature)
	}
	return "", false, nil
}

// gatedBinary reads a fixed-size binary field. Its zero is no bytes at all, which the size check
// refuses, so a document that carries one at a version that does not is always a value.
func (f *stateFields) gatedBinary(key string, size int) ([]byte, error) {
	feature, carried := f.gated(key)
	if !carried && !f.atNext(key) {
		return nil, nil
	}
	if !carried {
		return nil, RequireFeature(f.version, feature)
	}
	return f.binary(key, size)
}

// gatedStorage reads the storage element of a database row, whose zero is StorageDisk rather than the
// empty string: absent, or present as disk, the row is a disk database; present as any other word,
// the version must carry it.
func (f *stateFields) gatedStorage() (byte, error) {
	feature, carried := f.gated("storage")
	if !carried && !f.atNext("storage") {
		return StorageDisk, nil
	}
	word, err := f.str("storage")
	if err != nil {
		return 0, err
	}
	storage, err := ParseStorageWord(word)
	if err != nil || carried || storage == StorageDisk {
		return storage, err
	}
	return StorageDisk, RequireFeature(f.version, feature)
}

// gatedDurability reads the optional durability element of a database row: absent is durable (the
// writer leaves it out for a durable row), and a buffered word is refused by the item's name when the
// document's version does not carry it.
func (f *stateFields) gatedDurability() (byte, error) {
	if !f.atNext("durability") {
		return DurabilityDurable, nil
	}
	feature, carried := f.gated("durability")
	word, err := f.str("durability")
	if err != nil {
		return 0, err
	}
	durability, err := ParseDurabilityWord(word)
	if err != nil || carried || durability == DurabilityDurable {
		return durability, err
	}
	return DurabilityDurable, RequireFeature(f.version, feature)
}

func (f *stateFields) take(key string, want bsontype.Type) (bsoncore.Value, error) {
	if f.pos >= len(f.elems) {
		return bsoncore.Value{}, stateRefusal("%s is missing field %q: every field is written, in the canonical order", f.where, key)
	}
	e := f.elems[f.pos]
	got := e.Key()
	if got != key {
		if strings.Contains(got, "bucket") {
			return bsoncore.Value{}, stateRefusal("%s carries the field %q, but cluster state holds no bucket declarations: a declaration is a document in the ring, so drop the field", f.where, got)
		}
		return bsoncore.Value{}, differs(stateRefusal("%s has field %q where %q is expected: fields appear once, in the canonical order, with no unknown field", f.where, got, key),
			"has the field %q, which this build does not read", got)
	}
	f.pos++
	v := e.Value()
	if v.Type != want {
		return bsoncore.Value{}, stateRefusal("%s field %q has BSON type %s, want %s", f.where, key, v.Type, want)
	}
	return v, nil
}

func (f *stateFields) finish() error {
	if f.pos < len(f.elems) {
		extra := f.elems[f.pos].Key()
		if strings.Contains(extra, "bucket") {
			return stateRefusal("%s carries the field %q, but cluster state holds no bucket declarations: a declaration is a document in the ring, so drop the field", f.where, extra)
		}
		return differs(stateRefusal("%s has an unknown field %q after its last known field", f.where, extra),
			"has the field %q, which this build does not read", extra)
	}
	return nil
}

// The accessors below read a value's raw bytes themselves and check every
// length first, because bsoncore's own accessors panic on a short or
// mistyped value and this input comes off the network.

func (f *stateFields) int64(key string) (int64, error) {
	v, err := f.take(key, bson.TypeInt64)
	if err != nil {
		return 0, err
	}
	if len(v.Data) != 8 {
		return 0, stateRefusal("%s field %q is %d bytes, want an 8-byte int64", f.where, key, len(v.Data))
	}
	return int64(binary.LittleEndian.Uint64(v.Data)), nil
}

func (f *stateFields) int32(key string) (int32, error) {
	v, err := f.take(key, bson.TypeInt32)
	if err != nil {
		return 0, err
	}
	if len(v.Data) != 4 {
		return 0, stateRefusal("%s field %q is %d bytes, want a 4-byte int32", f.where, key, len(v.Data))
	}
	return int32(binary.LittleEndian.Uint32(v.Data)), nil
}

// stateString reads a BSON string value: a length that matches the bytes, one
// trailing NUL, no other NUL, valid UTF-8.
func stateString(where, key string, raw []byte) (string, error) {
	if len(raw) < 5 || int(binary.LittleEndian.Uint32(raw)) != len(raw)-4 {
		return "", stateRefusal("%s field %q has a string length prefix that disagrees with its bytes", where, key)
	}
	body := raw[4:]
	if body[len(body)-1] != 0 {
		return "", stateRefusal("%s field %q is a string without its trailing NUL byte", where, key)
	}
	body = body[:len(body)-1]
	if bytes.IndexByte(body, 0) >= 0 {
		return "", stateRefusal("%s field %q contains an embedded NUL byte: ids, names and addresses are plain text", where, key)
	}
	if !utf8.Valid(body) {
		return "", stateRefusal("%s field %q is not valid UTF-8", where, key)
	}
	return string(body), nil
}

func (f *stateFields) str(key string) (string, error) {
	v, err := f.take(key, bson.TypeString)
	if err != nil {
		return "", err
	}
	return stateString(f.where, key, v.Data)
}

// optClientAddr reads client_addr when the next field is that one. It is written only when
// set, so a written empty value or one over MaxClientAddrBytes is a second spelling and is
// refused.
func (f *stateFields) optClientAddr() (string, error) {
	if !f.atNext("client_addr") {
		return "", nil
	}
	feature, carried := f.gated("client_addr")
	text, err := f.str("client_addr")
	if err != nil {
		return "", err
	}
	if !carried {
		// The encoder writes the field only when it is set, so only the empty value is its zero.
		if text != "" {
			return "", RequireFeature(f.version, feature)
		}
		return "", nil
	}
	if text == "" || len(text) > MaxClientAddrBytes {
		return "", stateRefusal("%s field \"client_addr\" is %d bytes: it is written only when set, and holds at most %d bytes", f.where, len(text), MaxClientAddrBytes)
	}
	return text, nil
}

func (f *stateFields) boolean(key string) (bool, error) {
	v, err := f.take(key, bson.TypeBoolean)
	if err != nil {
		return false, err
	}
	if len(v.Data) != 1 || v.Data[0] > 1 {
		return false, stateRefusal("%s field %q is not a canonical boolean: its byte must be 0 or 1", f.where, key)
	}
	return v.Data[0] == 1, nil
}

// binary returns a generic-subtype binary of exactly size bytes, copied.
func (f *stateFields) binary(key string, size int) ([]byte, error) {
	v, err := f.take(key, bson.TypeBinary)
	if err != nil {
		return nil, err
	}
	if len(v.Data) < 5 || int(binary.LittleEndian.Uint32(v.Data)) != len(v.Data)-5 {
		return nil, stateRefusal("%s field %q has a binary length prefix that disagrees with its bytes", f.where, key)
	}
	if subtype := v.Data[4]; subtype != 0 {
		return nil, stateRefusal("%s field %q has binary subtype 0x%02x, want 0x00", f.where, key, subtype)
	}
	payload := v.Data[5:]
	if len(payload) != size {
		return nil, stateRefusal("%s field %q is %d bytes, want %d", f.where, key, len(payload), size)
	}
	return slices.Clone(payload), nil
}

// rows reads an array field whose elements all have type rowType and are
// keyed "0", "1", ... in order, and hands each element's raw value to read.
func (f *stateFields) rows(key string, rowType bsontype.Type, read func(i int, raw []byte) error) error {
	v, err := f.take(key, bson.TypeArray)
	if err != nil {
		return err
	}
	inner, err := newStateFields(f.where+" "+key, bsoncore.Document(v.Data))
	if err != nil {
		return err
	}
	for i, e := range inner.elems {
		if e.Key() != strconv.Itoa(i) {
			return stateRefusal("%s %s has index key %q where %q is expected", f.where, key, e.Key(), strconv.Itoa(i))
		}
		ev := e.Value()
		if ev.Type != rowType {
			return stateRefusal("%s %s[%d] has BSON type %s, want %s", f.where, key, i, ev.Type, rowType)
		}
		if err := read(i, ev.Data); err != nil {
			return err
		}
	}
	return nil
}

func decodeStateWord(word string) (MemberState, error) {
	for s := MemberJoining; s <= MemberRemoved; s++ {
		if s.String() == word {
			return s, nil
		}
	}
	return 0, differs(stateRefusal("member state %q is not a state: use joining, active, down, leaving, dead or removed", word),
		"holds the value %q for member state, which this build does not accept", word)
}

// DecodeClusterState reads a document written by EncodeClusterState and
// refuses everything else with INVALID_ARGUMENT: trailing bytes, an unknown,
// repeated, missing or reordered field, any bucket field, a wrong type, an
// unknown member state, an array that is not strictly sorted, and a bitmap
// that is not 1024 bytes. There is one accepted byte string per state.
func DecodeClusterState(raw []byte) (ClusterState, error) {
	var st ClusterState
	if len(raw) < 5 || int(binary.LittleEndian.Uint32(raw)) != len(raw) {
		return st, stateRefusal("cluster state is %d bytes but its length prefix says otherwise: it must be exactly one BSON document with no trailing bytes", len(raw))
	}
	top, err := newStateFields("cluster state", raw)
	if err != nil {
		return st, err
	}
	version, err := top.int32("v")
	if err != nil {
		return st, err
	}
	if version != stateVersion {
		return st, differs(stateRefusal("cluster state version %d is not supported: this build reads version %d", version, stateVersion),
			"is version %d and this build reads version %d", version, stateVersion)
	}
	if st.ClusterVersion, err = decodeClusterVersion(top); err != nil {
		return st, err
	}
	// From here the document is judged at the version its own bytes declare: every field the
	// table places above it may only be absent.
	top.snapshotPath, top.version = snapshotPathPrefix, st.ClusterVersion
	id, err := top.gatedBinary("cluster_id", len(st.ClusterID))
	if err != nil {
		return st, err
	}
	copy(st.ClusterID[:], id)
	if st.Epoch, err = top.gatedInt64("epoch"); err != nil {
		return st, err
	}
	if st.StateSeq, err = top.gatedInt64("state_seq"); err != nil {
		return st, err
	}
	if st.NextDatabaseID, err = top.gatedInt64("next_database_id"); err != nil {
		return st, err
	}

	err = top.rows("voters", bson.TypeString, func(i int, raw []byte) error {
		s, err := stateString("cluster state", "voters", raw)
		if err != nil {
			return err
		}
		if i > 0 && s == st.Voters[i-1] {
			return stateRefusal("voter %q appears twice in the cluster state: list each voter once", s)
		}
		if i > 0 && s < st.Voters[i-1] {
			return stateRefusal("cluster state voters are not strictly sorted by id at %q: write them with EncodeClusterState", s)
		}
		st.Voters = append(st.Voters, s)
		return nil
	})
	if err != nil {
		return st, err
	}

	err = top.rows("members", bson.TypeEmbeddedDocument, func(i int, raw []byte) error {
		m, err := decodeStateMember(raw, st.ClusterVersion)
		if err != nil {
			return fmt.Errorf("members[%d]: %w", i, err)
		}
		if i > 0 && m.ID == st.Members[i-1].ID {
			return stateRefusal("member %q appears twice in the cluster state: list each member once, a member id is unique", m.ID)
		}
		if i > 0 && m.ID < st.Members[i-1].ID {
			return stateRefusal("cluster state members are not strictly sorted by id at %q: write them with EncodeClusterState", m.ID)
		}
		st.Members = append(st.Members, m)
		return nil
	})
	if err != nil {
		return st, err
	}

	err = top.rows("databases", bson.TypeEmbeddedDocument, func(i int, raw []byte) error {
		d, err := decodeStateDatabase(raw, st.ClusterVersion)
		if err != nil {
			return fmt.Errorf("databases[%d]: %w", i, err)
		}
		if i > 0 && d.Name == st.Databases[i-1].Name {
			return stateRefusal("database %q appears twice in the cluster state: list each database once, a database name is unique", d.Name)
		}
		if i > 0 && d.Name < st.Databases[i-1].Name {
			return stateRefusal("cluster state databases are not strictly sorted by name at %q: write them with EncodeClusterState", d.Name)
		}
		st.Databases = append(st.Databases, d)
		return nil
	})
	if err != nil {
		return st, err
	}

	err = top.rows("seed_bitmaps", bson.TypeEmbeddedDocument, func(i int, raw []byte) error {
		b, err := decodeStateBitmap(raw, st.ClusterVersion)
		if err != nil {
			return fmt.Errorf("seed_bitmaps[%d]: %w", i, err)
		}
		if i > 0 && compareBitmaps(b, st.SeedBitmaps[i-1]) == 0 {
			return stateRefusal("seed bitmap for node %q database %d appears twice in the cluster state: list each (node, db_id) once", b.Node, b.DBID)
		}
		if i > 0 && compareBitmaps(b, st.SeedBitmaps[i-1]) < 0 {
			return stateRefusal("cluster state seed_bitmaps are not strictly sorted by (node, db_id) at (%q, %d): write them with EncodeClusterState", b.Node, b.DBID)
		}
		st.SeedBitmaps = append(st.SeedBitmaps, b)
		return nil
	})
	if err != nil {
		return st, err
	}

	sv, err := top.take("settings", bson.TypeEmbeddedDocument)
	if err != nil {
		return st, err
	}
	if st.Settings, err = decodeStateSettings(sv.Data, st.ClusterVersion); err != nil {
		return st, err
	}
	if st.PriorStopBoundMs, err = top.gatedInt64("prior_stop_bound_ms"); err != nil {
		return st, err
	}
	if st.PriorStopBoundSeq, err = top.gatedInt64("prior_stop_bound_seq"); err != nil {
		return st, err
	}
	if err := checkStopBoundHistory(st.PriorStopBoundMs, st.PriorStopBoundSeq, st.StateSeq); err != nil {
		return st, err
	}
	if err := decodeUsers(top, &st); err != nil {
		return st, err
	}
	if err := decodeTrust(top, &st); err != nil {
		return st, err
	}
	if err := top.finish(); err != nil {
		return st, err
	}
	return st, nil
}

// decodeTrust reads the trust chain when the state carries one: genesis, genesis_sig and ledger,
// together. It checks shapes, as the rest of the decoder does; the signatures were verified by
// the appliers that wrote the fields, and a joiner verifies them again in its replay.
func decodeTrust(top *stateFields, st *ClusterState) error {
	if top.pos >= len(top.elems) || top.elems[top.pos].Key() != "genesis" {
		return nil
	}
	var err error
	if st.Genesis, err = top.bytes("genesis"); err != nil {
		return err
	}
	if len(st.Genesis) == 0 {
		return stateRefusal("cluster state field \"genesis\" is empty: it is written only when the state holds a genesis record")
	}
	if st.GenesisSig, err = top.binary("genesis_sig", ed25519.SignatureSize); err != nil {
		return err
	}
	st.Ledger, err = top.ledger("ledger")
	return err
}

// optPublicKey reads public_key when the next field is that one; it is written only when set.
func (f *stateFields) optPublicKey() ([]byte, error) {
	if !f.atNext("public_key") {
		return nil, nil
	}
	if feature, carried := f.gated("public_key"); !carried {
		return nil, RequireFeature(f.version, feature)
	}
	return f.binary("public_key", trustKeyBytes)
}

// decodeClusterVersion reads the cluster_version field: 1 to 255, since a state that is written
// has been bootstrapped and a level is one byte.
func decodeClusterVersion(top *stateFields) (uint8, error) {
	version, err := top.int32("cluster_version")
	if err != nil {
		return 0, err
	}
	if version < 1 || version > 255 {
		return 0, stateRefusal("cluster state field \"cluster_version\" is %d, and a cluster version is 1 to 255", version)
	}
	return uint8(version), nil
}

func decodeStateMember(raw []byte, version uint8) (Member, error) {
	var m Member
	f, err := newSnapshotFields("member", bsoncore.Document(raw), "snapshot.members[].", version)
	if err != nil {
		return m, err
	}
	if m.ID, _, err = f.gatedStr("id"); err != nil {
		return m, err
	}
	if m.Incarnation, err = f.gatedInt64("incarnation"); err != nil {
		return m, err
	}
	if m.DataAddr, _, err = f.gatedStr("data_addr"); err != nil {
		return m, err
	}
	if m.ClientAddr, err = f.optClientAddr(); err != nil {
		return m, err
	}
	word, hasWord, err := f.gatedStr("state")
	if err != nil {
		return m, err
	}
	if hasWord {
		if m.State, err = decodeStateWord(word); err != nil {
			return m, err
		}
	}
	if m.Suffrage, _, err = f.gatedStr("suffrage"); err != nil {
		return m, err
	}
	if m.Witness, err = f.gatedBool("witness"); err != nil {
		return m, err
	}
	if m.JoinedEpoch, err = f.gatedInt64("joined_epoch"); err != nil {
		return m, err
	}
	if m.JoinedStateSeq, err = f.gatedInt64("joined_state_seq"); err != nil {
		return m, err
	}
	if m.DownSinceEpoch, err = f.gatedInt64("down_since_epoch"); err != nil {
		return m, err
	}
	if m.LiveSinceEpoch, err = f.gatedInt64("live_since_epoch"); err != nil {
		return m, err
	}
	if m.PublicKey, err = f.optPublicKey(); err != nil {
		return m, err
	}
	if err := checkMemberRow(m); err != nil {
		return m, err
	}
	return m, f.finish()
}

func decodeStateDatabase(raw []byte, version uint8) (Database, error) {
	var d Database
	f, err := newSnapshotFields("database", bsoncore.Document(raw), "snapshot.databases[].", version)
	if err != nil {
		return d, err
	}
	if d.Name, _, err = f.gatedStr("name"); err != nil {
		return d, err
	}
	if d.ID, err = f.gatedInt64("id"); err != nil {
		return d, err
	}
	if d.RF, err = f.gatedInt32("rf"); err != nil {
		return d, err
	}
	if d.SchemaVersion, err = f.gatedInt64("schema_version"); err != nil {
		return d, err
	}
	if d.Storage, err = f.gatedStorage(); err != nil {
		return d, err
	}
	if d.Durability, err = f.gatedDurability(); err != nil {
		return d, err
	}
	return d, f.finish()
}

func decodeStateBitmap(raw []byte, version uint8) (SeedBitmap, error) {
	var b SeedBitmap
	f, err := newSnapshotFields("seed bitmap", bsoncore.Document(raw), "snapshot.seed_bitmaps[].", version)
	if err != nil {
		return b, err
	}
	if b.Node, _, err = f.gatedStr("node"); err != nil {
		return b, err
	}
	if b.DBID, err = f.gatedInt64("db_id"); err != nil {
		return b, err
	}
	if b.Bits, err = f.binary("bits", seedBitmapBytes); err != nil {
		return b, err
	}
	return b, f.finish()
}

func decodeStateSettings(raw []byte, version uint8) (Settings, error) {
	var s Settings
	f, err := newSnapshotFields("settings", bsoncore.Document(raw), "snapshot.settings.", version)
	if err != nil {
		return s, err
	}
	if s.StaleReads, err = f.gatedBool("stale_reads"); err != nil {
		return s, err
	}
	for _, field := range []struct {
		key string
		dst *int64
	}{
		{"heartbeat_ms", &s.HeartbeatMs}, {"step_down_ms", &s.StepDownMs}, {"failover_ms", &s.FailoverMs},
		{"dead_ms", &s.DeadMs}, {"probe_interval_ms", &s.ProbeIntervalMs}, {"probe_timeout_ms", &s.ProbeTimeoutMs},
	} {
		if *field.dst, err = f.gatedInt64(field.key); err != nil {
			return s, err
		}
	}
	if s.ProbeFailures, err = f.gatedInt32("probe_failures"); err != nil {
		return s, err
	}
	return s, f.finish()
}
