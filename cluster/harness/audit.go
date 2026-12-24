package harness

// The acknowledged-write audit.
//
// The audit sends every write as a RING_KEYED frame to wire.NewRingHandler, the handler a
// client connection reaches, because a write through Node.Insert once hid a ring-entry insert
// that answered 'applied' and stored nothing (BUG-0918). It reads every acknowledged key back the
// same way through every running member after the cluster settles. It never calls a Node write
// method.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// AuditName is the Verdict name of the audit.
const AuditName = "acknowledged-ring-writes-readable"

// AuditOptions names the bucket the audit writes to and the seed it reports failures under.
// The bucket declares a string field "name" and an int field "seq", as the ledger's does.
type AuditOptions struct {
	DB, Bucket string
	Seed       int64
}

// auditAllowAll admits every request: the audit is about routing and acknowledgement, not grants.
type auditAllowAll struct{}

func (auditAllowAll) Authorize(context.Context, wire.RingAccess) error { return nil }

func auditNext(_ context.Context, frame *transport.Frame) (*transport.Frame, error) {
	return nil, fmt.Errorf("the audit sent opcode %v to the ring handler's fallthrough", frame.Opcode)
}

// ringEntry is one node's ring handler and the bucket header a RING_KEYED frame needs.
type ringEntry struct {
	handler                        transport.RequestHandler
	bucketID                       uint64
	declVersion, schemaVersionSeen int64
	nameID, seqID                  uint16
}

type auditAck struct {
	Ack
	key, step string
	seq       int64
}

// Audit writes unique keys through the ring server entry and reads the acknowledged ones back.
type Audit struct {
	l    *Ledger
	opts AuditOptions

	mu      sync.Mutex
	entries map[*wire.Node]*ringEntry
	counter int64
	acks    []auditAck
	refused int
	read    map[string]bool
}

// NewAudit returns an empty audit; l supplies the replication factor an ack is judged against.
func NewAudit(l *Ledger, opts AuditOptions) *Audit {
	return &Audit{l: l, opts: opts, entries: map[*wire.Node]*ringEntry{}, read: map[string]bool{}}
}

func (a *Audit) requestID(counter int64) [16]byte {
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], uint64(a.opts.Seed))
	binary.BigEndian.PutUint64(id[8:], uint64(counter))
	id[0] |= 0xA0
	return id
}

// entry returns the ring entry of node, describing the bucket the first time it is asked.
func (a *Audit) entry(ctx context.Context, node *wire.Node) (*ringEntry, error) {
	a.mu.Lock()
	known := a.entries[node]
	a.mu.Unlock()
	if known != nil {
		return known, nil
	}
	handler, err := wire.NewRingHandler(node, auditNext, auditAllowAll{})
	if err != nil {
		return nil, fmt.Errorf("opening the ring handler: %w", err)
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: a.opts.DB, Bucket: a.opts.Bucket})
	if err != nil {
		return nil, fmt.Errorf("encoding describe bucket: %w", err)
	}
	frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0xAD}, payload))
	if err != nil {
		return nil, fmt.Errorf("describing %s.%s through the ring entry: %w", a.opts.DB, a.opts.Bucket, err)
	}
	if frame.Opcode != transport.OpRingReply {
		return nil, ringRefusalOf(frame, "describing "+a.opts.DB+"."+a.opts.Bucket)
	}
	header, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil {
		return nil, fmt.Errorf("decoding the describe bucket reply: %w", err)
	}
	made := &ringEntry{handler: handler, bucketID: header.BucketID, declVersion: header.DeclVersion, schemaVersionSeen: header.SchemaVersionSeen}
	for _, field := range header.Fields {
		switch field.Name {
		case "name":
			made.nameID = field.ID
		case "seq":
			made.seqID = field.ID
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries[node] = made
	return made, nil
}

// describes asks member, through its ring entry, to describe record's bucket and returns what
// is wrong with the answer: "" when the bucket is there with every field the DDL acknowledged.
// The error is the refusal behind the problem, when there was one.
func (a *Audit) describes(ctx context.Context, c *Cluster, member string, record ddlRecord) (string, error) {
	node, nodeUp := c.nodeIfRunning(member)
	if !nodeUp {
		return fmt.Sprintf("node %s is not running", member), nil
	}
	handler, err := wire.NewRingHandler(node, auditNext, auditAllowAll{})
	if err != nil {
		return fmt.Sprintf("opening the ring handler of %s: %v", member, err), nil
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: a.opts.DB, Bucket: record.bucket})
	if err != nil {
		return fmt.Sprintf("encoding describe bucket: %v", err), nil
	}
	frame, err := handler(ctx, transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0xAD, 0x01}, payload))
	if err != nil {
		return fmt.Sprintf("describing through %s: %v", member, err), err
	}
	if frame.Opcode != transport.OpRingReply {
		refusal := ringRefusalOf(frame, "describe bucket")
		return fmt.Sprintf("describing through %s was refused: %v", member, refusal), refusal
	}
	header, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil {
		return fmt.Sprintf("decoding the describe reply of %s: %v", member, err), nil
	}
	if record.addedField != "" && !slices.ContainsFunc(header.Fields, func(field wire.RingAdminReplyField) bool { return field.Name == record.addedField }) {
		return fmt.Sprintf("described through %s without the field %q the alter acknowledged", member, record.addedField), nil
	}
	return "", nil
}

// freed lists the system bucket through member and returns what is left of record's dropped
// bucket: "" when neither its declaration (keyed by the name) nor its reverse-index document
// (keyed by the id, naming the bucket) is there. A drop that stops between its two deletes leaves
// the second, and with it the id, which nothing then frees (BUG-1133). The error is the refusal
// behind the problem, when there was one.
func (a *Audit) freed(ctx context.Context, c *Cluster, member string, record ddlRecord) (string, error) {
	node, nodeUp := c.nodeIfRunning(member)
	if !nodeUp {
		return fmt.Sprintf("node %s is not running", member), nil
	}
	listed, err := node.List(ctx, a.opts.DB, "_buckets", nil, 0)
	if err != nil {
		return fmt.Sprintf("listing _buckets through %s: %v", member, err), err
	}
	documents := make([]bson.Raw, 0, len(listed))
	for _, entry := range listed {
		documents = append(documents, bson.Raw(entry.Body))
	}
	return leftOfDrop(member, record.bucket, documents), nil
}

// leftOfDrop judges the _buckets documents member lists for the dropped bucket: "" when neither
// its declaration nor its dropping reverse-index document is among them.
func leftOfDrop(member, bucket string, documents []bson.Raw) string {
	for _, document := range documents {
		if name, isDeclaration := document.Lookup("_id_").StringValueOK(); isDeclaration {
			if name == bucket {
				return fmt.Sprintf("%s still lists the declaration of the dropped bucket", member)
			}
			continue
		}
		// Only a dropping document is the drop's: the drop marks it before it bumps. An active one
		// naming the bucket is the orphan of a create interrupted between its two inserts and
		// retried under a new id, which no declaration ever held (BUG-1143).
		name, _ := document.Lookup("name").StringValueOK()
		state, _ := document.Lookup("state").StringValueOK()
		if name == bucket && state == machine.StateDropping {
			return fmt.Sprintf("%s still lists the reverse-index document of the dropped bucket, so its id is not freed", member)
		}
	}
	return ""
}

// ringRefusalOf turns an OpError frame into the *cluster.Error a driver would return.
func ringRefusalOf(frame *transport.Frame, doing string) error {
	refusal, err := wire.DecodeRingError(frame.Payload)
	if err != nil {
		return fmt.Errorf("%s: undecodable refusal: %w", doing, err)
	}
	return &cluster.Error{Code: refusal.Code, Message: refusal.Message}
}

func (e *ringEntry) keyed(ctx context.Context, requestID [16]byte, request wire.RingKeyedRequest) (wire.RingReply, error) {
	payload, err := wire.EncodeRingKeyed(request)
	if err != nil {
		return wire.RingReply{}, fmt.Errorf("encoding the RING_KEYED frame: %w", err)
	}
	frame, err := e.handler(ctx, transport.NewFrameWithID(transport.OpRingKeyed, requestID, payload))
	if err != nil {
		return wire.RingReply{}, err
	}
	if frame.Opcode != transport.OpRingReply {
		return wire.RingReply{}, ringRefusalOf(frame, "RING_KEYED")
	}
	reply, err := wire.DecodeRingReply(frame.Payload)
	if err != nil {
		return wire.RingReply{}, fmt.Errorf("decoding the RING_KEYED reply: %w", err)
	}
	return reply, nil
}

func ringValue(value any) ([]byte, error) {
	kind, raw, err := bson.MarshalValue(value)
	if err != nil {
		return nil, fmt.Errorf("encoding %v: %w", value, err)
	}
	return append([]byte{byte(kind)}, raw...), nil
}

// insertOp is the RING_KEYED insert of key with the audit's body {name: "audit", seq}.
func (e *ringEntry) insertOp(key string, seq int64) (cluster.Op, error) {
	encID, err := store.EncodeComponent(key)
	if err != nil {
		return cluster.Op{}, fmt.Errorf("encoding the id %q: %w", key, err)
	}
	idValue, err := ringValue(key)
	if err != nil {
		return cluster.Op{}, err
	}
	nameValue, err := ringValue("audit")
	if err != nil {
		return cluster.Op{}, err
	}
	seqValue, err := ringValue(seq)
	if err != nil {
		return cluster.Op{}, err
	}
	fields := []cluster.FieldOp{{FieldID: e.nameID, Value: nameValue}, {FieldID: e.seqID, Value: seqValue}}
	slices.SortFunc(fields, func(left, right cluster.FieldOp) int { return int(left.FieldID) - int(right.FieldID) })
	return cluster.Op{
		Class: cluster.OpInsert, BucketID: e.bucketID, DeclVersion: e.declVersion, SchemaVersionSeen: e.schemaVersionSeen,
		EncID: encID, IDValue: idValue, Fields: fields,
	}, nil
}

var outcomeOfWord = map[string]machine.Outcome{
	"applied":          machine.OutcomeApplied,
	"applied_degraded": machine.OutcomeAppliedDegraded,
}

// Write inserts a fresh key through the ring handler of node via and records the
// acknowledgement under step, the words the failure line will carry. It returns the key. A
// refusal, and an answer that is not applied or applied_degraded, is not an acknowledgement and
// is returned as an error.
func (a *Audit) Write(ctx context.Context, c *Cluster, via, step string) (string, error) {
	key, err := a.write(ctx, c, via, step)
	if err != nil {
		a.mu.Lock()
		a.refused++
		a.mu.Unlock()
	}
	return key, err
}

func (a *Audit) write(ctx context.Context, c *Cluster, via, step string) (string, error) {
	a.mu.Lock()
	a.counter++
	counter := a.counter
	a.mu.Unlock()
	key := fmt.Sprintf("audit-%d", counter)
	running := c.Running()
	node, nodeUp := c.nodeIfRunning(via)
	if !nodeUp || !slices.Contains(running, via) {
		return key, fmt.Errorf("node %s is not running", via)
	}
	entry, err := a.entry(ctx, node)
	if err != nil {
		return key, err
	}
	op, err := entry.insertOp(key, counter)
	if err != nil {
		return key, err
	}
	reply, err := entry.keyed(ctx, a.requestID(counter), wire.RingKeyedRequest{Op: op})
	if err != nil {
		return key, fmt.Errorf("RING_KEYED insert of %s through %s: %w", key, via, err)
	}
	outcome, acknowledged := outcomeOfWord[reply.WriteOutcome]
	if !acknowledged {
		return key, fmt.Errorf("RING_KEYED insert of %s through %s was answered %q, which is not an acknowledgement", key, via, reply.WriteOutcome)
	}
	ack := Ack{
		Client: "audit", ID: key, Seq: counter, Outcome: outcome, RF: a.l.rfOf(c, via), Via: via, ServedBy: reply.ServedBy, Running: running, At: time.Now(),
	}
	if reply.CopiesConfirmed != nil {
		ack.Copies = uint8(*reply.CopiesConfirmed)
	}
	if reply.Position != nil {
		ack.Pos = *reply.Position
	}
	a.FeedAck(ack, step)
	return key, nil
}

// FeedAck records an acknowledgement of ack.ID with body seq ack.Seq. Write calls it; a test of
// the audit calls it by hand to stand in for an acknowledgement the cluster did not honour.
func (a *Audit) FeedAck(ack Ack, step string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.acks = append(a.acks, auditAck{Ack: ack, key: ack.ID, step: step, seq: ack.Seq})
}

// ReadMembers is the members the read-back has asked, sorted.
func (a *Audit) ReadMembers() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Sorted(maps.Keys(a.read))
}

// Acks returns a copy of the acknowledgements in the order they were recorded.
func (a *Audit) Acks() []Ack {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Ack, len(a.acks))
	for i, ack := range a.acks {
		out[i] = ack.Ack
	}
	return out
}

// readBack is one RING_KEYED get of key through node: whether it was found and the body's seq.
func (a *Audit) readBack(ctx context.Context, c *Cluster, member, key string) (found bool, name string, seq int64, err error) {
	node, nodeUp := c.nodeIfRunning(member)
	if !nodeUp {
		return false, "", 0, fmt.Errorf("node %s is not running", member)
	}
	entry, err := a.entry(ctx, node)
	if err != nil {
		return false, "", 0, err
	}
	a.mu.Lock()
	a.read[member] = true
	a.mu.Unlock()
	encID, err := store.EncodeComponent(key)
	if err != nil {
		return false, "", 0, fmt.Errorf("encoding the id %q: %w", key, err)
	}
	read := wire.RingRead{Class: wire.RingClassGet, BucketID: entry.bucketID, DeclVersion: entry.declVersion, SchemaVersionSeen: entry.schemaVersionSeen, EncID: encID}
	reply, err := entry.keyed(ctx, [16]byte{0xAE}, wire.RingKeyedRequest{Read: &read})
	if err != nil {
		return false, "", 0, err
	}
	if reply.Found == nil || !*reply.Found || len(reply.Elements) != 1 {
		return false, "", 0, nil
	}
	body := bson.Raw(reply.Elements[0])
	name, _ = body.Lookup("name").StringValueOK()
	seq, _ = body.Lookup("seq").AsInt64OK()
	return true, name, seq, nil
}

// Verify reads every acknowledged key back through every running member, re-reading until
// settle has passed because a member that has just restarted is still catching up. An id in
// lost is listed as excused with its reason; every other key must read back with the name and
// seq it was acknowledged with, or the verdict names the key, the seed and the step.
// The deadline is shared by every key, so a late key gets fewer retries than an early one:
// that can only turn a slow catch-up into a false failure, never a missing key into a pass.
func (a *Audit) Verify(ctx context.Context, c *Cluster, settle time.Duration, lost map[string]string) Verdict {
	a.mu.Lock()
	acks := slices.Clone(a.acks)
	refused := a.refused
	a.mu.Unlock()
	// One deadline for the whole audit: once the cluster has had settle to catch up, a key that
	// is still wrong is judged on its first read, so a run that lost many keys does not wait
	// settle for each of them.
	deadline := time.Now().Add(settle)
	var problems, excused []string
	for _, ack := range acks {
		if reason, declared := lost[ack.key]; declared {
			excused = append(excused, fmt.Sprintf("%s (outcome %v, %d of %d copies, %s): %s", ack.key, ack.Outcome, ack.Copies, ack.RF, ack.step, reason))
			continue
		}
		for _, member := range c.Running() {
			if problem := a.settleKey(ctx, c, member, ack, deadline, settle); problem != "" {
				problems = append(problems, problem)
			}
		}
	}
	verdict := Verdict{Name: AuditName, OK: len(problems) == 0, Problems: problems, Excused: excused}
	verdict.Detail = fmt.Sprintf("%d acknowledged ring writes (%d refused), %d excused by the declared loss set", len(acks), refused, len(excused))
	if len(acks) == 0 {
		verdict.OK = false
		verdict.Detail = fmt.Sprintf("no write was acknowledged through the ring entry (%d refused): the audit certified nothing", refused)
	}
	if len(problems) > 0 {
		verdict.Detail = strings.Join(problems, "; ")
	}
	return verdict
}

// settleKey re-reads key through member until it matches ack or the deadline has passed, and returns
// the problem it found last, or "" when it read back as acknowledged.
func (a *Audit) settleKey(ctx context.Context, c *Cluster, member string, ack auditAck, deadline time.Time, settle time.Duration) string {
	for {
		found, name, seq, err := a.readBack(ctx, c, member, ack.key)
		var problem string
		switch {
		case err != nil:
			problem = fmt.Sprintf("the read through %s was refused: %v", member, err)
		case !found:
			problem = fmt.Sprintf("not found through %s", member)
		case name != "audit" || seq != ack.seq:
			problem = fmt.Sprintf("read back through %s as name %q seq %d, acknowledged as name \"audit\" seq %d", member, name, seq, ack.seq)
		default:
			return ""
		}
		if time.Now().After(deadline) || errors.Is(ctx.Err(), context.Canceled) {
			return fmt.Sprintf("acknowledged write %s (seed %d, %s; acked via %s, served by %s, outcome %v, %d of %d copies): %s after %s",
				ack.key, a.opts.Seed, ack.step, ack.Via, ack.ServedBy, ack.Outcome, ack.Copies, ack.RF, problem, settle)
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}
