package wire

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// manyBatchRoom is the most a push many or put many may add to its batch (GAP-47 §3): the batch
// bound of the smallest memtable any member may run, less what an insert leaves for the dedupe
// entry and the pair record. It reads no setting of this node, because every copy must commit the
// same batch: an operation over a copy's bound fails there after the append, the replay meets the
// same bound, and the copy never catches up. The bound store/delivery_budget.go sizes by.
var manyBatchRoom = clusterBatchBytes - insertBatchReserve

// manyDryRunHook, when set, is called before each aggregate dry run of a many-element precondition,
// so a test can count the dry runs one write makes under the pair lock. Nil in production.
var manyDryRunHook atomic.Pointer[func()]

// manyBatchEntries is the most keys such a batch may hold, from the same smallest memtable.
var manyBatchEntries = storage.BatchEntryBound(config.MemtableBatchBytes(config.MinMemtableMB))

// manyRefusal is check 6a of a push many or put many, in the order of GAP-47 §5.2: the shape, the
// arg's layout and count, each element in index order (its own checks, a repeated key, its expiry
// datetime), the live document, the aggregates' dry run in apply order and the batch need. The
// precondition takes its code and Explain its text, so the two cannot disagree. Code 0 admits the
// write; NOT_FOUND and FIELD_TYPE come with no text, which Explain words as for any store verb.
func (a *DocumentApplier) manyRefusal(slot uint16, db uint64, op cluster.Op) (cluster.Code, string, error) {
	field := op.WrittenFields()[0]
	where := fmt.Sprintf("document %x in bucket %d", op.EncID, op.BucketID)
	engine, code, err := a.preconditionEngine(db, op.BucketID, field.FieldID)
	if err != nil || code != 0 {
		return code, "", err
	}
	shape, fits := verbShapeOf(field.Verb, engine)
	if !fits {
		return cluster.CodeInvalidArgument, a.explainVerb(db, op, where), nil
	}
	verb, list, target := manyVerbName(shape), manyListName(shape), a.manyTarget(db, op)
	many, elementBad, refused := readManyArg(shape, field.Value)
	if refused != nil {
		return cluster.CodeInvalidArgument, refused.text(verb, list, target), nil
	}
	var expiring expiringStore
	if shape == shapeElements {
		if expiring, err = a.expiringStoreOf(db, op); err != nil {
			return 0, "", err
		}
	}
	if text := manyElementsRefusal(shape, many, elementBad, expiring, target); text != "" {
		return cluster.CodeInvalidArgument, text, nil
	}
	code, err = a.liveTarget(slot, db, op)
	switch {
	case err != nil:
		return 0, "", err
	case code == cluster.CodeInvalidArgument:
		return code, tombstoneText(where), nil
	case code != 0:
		return code, "", nil
	}
	snapshot := a.kv.NewSnapshot()
	defer snapshot.Discard()
	ref := a.fieldRef(slot, db, op.BucketID, op.EncID, field.FieldID, engine)
	changes, err := manyAggregateChanges(snapshot, ref, shape, many, len(op.Aggregates) > 0)
	if err != nil {
		return 0, "", fmt.Errorf("reading the elements a %s on field %d replaces: %w", verb, field.FieldID, err)
	}
	_, stamped := expireItemFor(op, field.FieldID)
	need := manyNeed{slot: slot, db: db, op: op, shape: shape, many: many, ref: ref, snapshot: snapshot, changes: changes,
		expires: shape == shapeElements && (stamped || expiring.found)}
	costs, aggErr := need.leading()
	var aggregateRefused *store.AggregateError
	switch {
	case errors.As(aggErr, &aggregateRefused):
		return cluster.CodeInvalidArgument, fmt.Sprintf("%s on %s: element %d (%s[%d]): %s",
			verb, target, aggregateRefused.Index, list, aggregateRefused.Index, aggregateRefusedText(aggregateRefused)), nil
	case aggErr != nil:
		return 0, "", fmt.Errorf("checking the aggregates of field %d: %w", field.FieldID, aggErr)
	}
	whole := costs[len(costs)-1]
	if whole.fits() {
		return 0, "", nil
	}
	// The need only grows with the count, so the leading elements that fit are the ones before the
	// first cost that does not. One element never fails to fit (at most 1 MiB and 16 aggregate keys).
	fit := 0
	for fit < len(costs) && costs[fit].fits() {
		fit++
	}
	return cluster.CodeInvalidArgument, fmt.Sprintf("%s on %s would write about %d bytes in one batch (its elements, their expiry entries and aggregates) and one write holds at most %d bytes so that every copy can apply it. Nothing was written. Send at most %d elements per call.",
		verb, target, whole.bytes, manyBatchRoom, fit), nil
}

// manyTarget names the field of op in a refusal: by name when the declaration can say, else by id.
func (a *DocumentApplier) manyTarget(db uint64, op cluster.Op) string {
	field := op.WrittenFields()[0]
	if namer, ok := a.engines.(expireNames); ok {
		if database, bucket, name, found := namer.ExpireNames(db, op.BucketID, field.FieldID); found {
			return fmt.Sprintf("field %q of bucket %q in database %q", name, bucket, database)
		}
	}
	return fmt.Sprintf("field %d of bucket %d", field.FieldID, op.BucketID)
}

// ManyRepeatedKeyRefusal is R3 for a hashStore or btreeStore: elements earlier and index of a put many both
// name key. The owner gives it, and cmd/gen-testvectors quotes it, so a driver's corpus holds the owner's own
// words.
func ManyRepeatedKeyRefusal(verb, target string, earlier, index int, key string) string {
	return fmt.Sprintf("%s on %s: elements %d and %d both name key %q. Nothing was written: no element of this call is stored. Give each key once, keeping the value you want, and send the call again.",
		verb, target, earlier, index, key)
}

// manyElementsRefusal runs the per-element checks of GAP-47 §5.2 step 3 in index order, so the
// lowest failing index wins whatever it fails: the element's own checks (R2, elementBad, found by
// the decoder), a key or heap entry an earlier element named (R3), and for a queue that expires its
// elements the datetime at the declared path (R4). "" when every element passes.
func manyElementsRefusal(shape verbShape, many manyArg, elementBad *manyArgError, expiring expiringStore, target string) string {
	verb, list := manyVerbName(shape), manyListName(shape)
	const nothing = "Nothing was written: no element of this call is stored."
	limit := many.count()
	if elementBad != nil {
		limit = elementBad.index
	}
	keys := make(map[string]int, limit)
	type heapPair struct {
		priority int64
		entryID  string
	}
	pairs := make(map[heapPair]int, limit)
	for i := range limit {
		switch shape {
		case shapeKeyedElements:
			key := many.Keyed[i].Key
			if earlier, repeated := keys[key]; repeated {
				return ManyRepeatedKeyRefusal(verb, target, earlier, i, key)
			}
			keys[key] = i
		case shapeHeapElements:
			entry := many.Heap[i]
			pair := heapPair{entry.Priority, entry.EntryID}
			if earlier, repeated := pairs[pair]; repeated {
				return fmt.Sprintf("%s on %s: elements %d and %d both name entry %q at priority %d. %s Give each (priority, entry id) once, keeping the element you want, and send the call again.",
					verb, target, earlier, i, entry.EntryID, entry.Priority, nothing)
			}
			pairs[pair] = i
		default:
			if !expiring.found {
				continue
			}
			if refusal := pushExpiryRefusal(expiring.database, expiring.bucket, expiring.field, expiring.path, many.Elements[i]); refusal != "" {
				return fmt.Sprintf("%s on %s: element %d (%s[%d]): %s. %s", verb, target, i, list, i, trimPeriod(refusal), nothing)
			}
		}
	}
	if elementBad != nil {
		return elementBad.text(verb, list, target)
	}
	return ""
}

func trimPeriod(text string) string {
	if len(text) > 0 && text[len(text)-1] == '.' {
		return text[:len(text)-1]
	}
	return text
}

// manyAggregateChanges is, per element in index order, the element it replaces and the element it
// stores, read from the snapshot the apply reads: the same reads applyMany makes. nil when the
// store keeps no aggregates and nothing is read.
func manyAggregateChanges(snapshot storage.KVSnapshot, ref store.FieldRef, shape verbShape, many manyArg, aggregates bool) ([]store.AggregateChange, error) {
	if !aggregates {
		return nil, nil
	}
	changes := make([]store.AggregateChange, many.count())
	for i := range changes {
		switch shape {
		case shapeElements:
			changes[i].Add = many.Elements[i]
		case shapeHeapElements:
			entry := many.Heap[i]
			old, found, err := heapElementAt(snapshot, ref, entry.Priority, entry.EntryID)
			if err != nil {
				return nil, err
			}
			if found {
				changes[i].Remove = old
			}
			changes[i].Add = entry.Element
		default:
			element := many.Keyed[i]
			old, found, err := store.FieldGet(snapshot, ref, element.Key)
			if err != nil {
				return nil, err
			}
			if found {
				changes[i].Remove = old
			}
			changes[i].Add = element.Element
		}
	}
	return changes, nil
}

// manyNeed computes what the first n elements of a many-element write add to its batch (GAP-47
// §3): each element's key, overhead and value in full (a copy is not assumed to keep a value out
// of line), the instance state, for an expiring queue one expiry entry per element, and each
// distinct aggregate key the ordered dry run touches at its actual length. The value-log threshold
// and the memtable are this node's settings and are not read.
type manyNeed struct {
	slot     uint16
	db       uint64
	op       cluster.Op
	shape    verbShape
	many     manyArg
	ref      store.FieldRef
	snapshot storage.KVSnapshot
	changes  []store.AggregateChange
	// expires is whether the apply writes an expiry entry per element: the record carries the
	// field's expire item, or the declaration the write is judged under expires the field.
	expires bool
}

// manyCost is a batch need in bytes and keys.
type manyCost struct {
	bytes   int64
	entries int64
}

func (c manyCost) fits() bool { return c.bytes <= manyBatchRoom && c.entries <= manyBatchEntries }

// leading is the need of every leading part of the list: costs[i] is what the first i+1 elements add
// to the batch. The aggregate keys come from one ordered dry run over the whole list, which also
// refuses the first element an aggregate cannot take (its *AggregateError), so a refusal costs the
// pair lock one dry run, not one per candidate count (GAP-47 §3, §5.5).
func (n manyNeed) leading() ([]manyCost, error) {
	prefix := n.ref.StorePrefix()
	count := n.many.count()
	var grown []store.AggregateKeys
	if len(n.changes) > 0 {
		if hook := manyDryRunHook.Load(); hook != nil {
			(*hook)()
		}
		var err error
		if grown, err = store.CheckAggregatesInOrder(n.snapshot, prefix, specsOf(n.op.Aggregates), n.changes); err != nil {
			return nil, err
		}
	}
	stateKey := store.FieldStateKey(prefix)
	running := manyCost{bytes: int64(len(stateKey) + batchEntryOverhead + len(store.EncodeFieldInstanceState(store.FieldInstanceState{}))), entries: 1}
	queueKey := len(store.FieldElementKey(prefix, storage.NSQueue, store.PositionRemainder(0)))
	expiryKey := 0
	if n.expires {
		rec := AppliedRecord{Slot: n.slot, DB: n.db, Op: n.op}
		expiryKey = len(storage.ExpiryKey(elementEntry(rec, n.ref.FieldID, 0, 0)))
	}
	costs := make([]manyCost, count)
	for i := range count {
		var keyLen, valueLen int
		switch n.shape {
		case shapeElements:
			keyLen, valueLen = queueKey, len(n.many.Elements[i])
		case shapeHeapElements:
			entry := n.many.Heap[i]
			remainder, err := store.HeapRemainder(entry.Priority, entry.EntryID)
			if err != nil {
				return nil, fmt.Errorf("keying heap entry %q: %w", entry.EntryID, err)
			}
			keyLen, valueLen = len(store.FieldElementKey(prefix, storage.NSQueue, remainder)), len(entry.Element)
		default:
			element := n.many.Keyed[i]
			remainder, err := store.KeyedRemainder(element.Key)
			if err != nil {
				return nil, fmt.Errorf("keying element %q: %w", element.Key, err)
			}
			keyLen, valueLen = len(store.FieldElementKey(prefix, storage.NSDocuments, remainder)), len(element.Element)
		}
		running.bytes += int64(keyLen + batchEntryOverhead + valueLen)
		running.entries++
		if n.expires {
			running.bytes += int64(expiryKey + batchEntryOverhead)
			running.entries++
		}
		costs[i] = running
		if grown != nil {
			costs[i].bytes += grown[i].KeyBytes + int64(grown[i].Keys*(aggregateValueMax+batchEntryOverhead))
			costs[i].entries += int64(grown[i].Keys)
		}
	}
	return costs, nil
}

// expiringStore is the expiry a queue field's elements are judged under, with the names a refusal
// gives; found is false when the field does not expire its elements.
type expiringStore struct {
	path                    string
	database, bucket, field string
	found                   bool
}

// expiringStoreOf finds op's field in the expiry the write is judged under (expireTable) and names
// it. The error is a failed read of the declaration.
func (a *DocumentApplier) expiringStoreOf(db uint64, op cluster.Op) (expiringStore, error) {
	if len(op.WrittenFields()) != 1 {
		return expiringStore{}, nil
	}
	table, err := a.expireTable(db, op)
	if err != nil {
		return expiringStore{}, err
	}
	for _, expiring := range table.Stores {
		if expiring.FieldID != op.WrittenFields()[0].FieldID {
			continue
		}
		named := expiringStore{path: string(expiring.Path), found: true,
			database: fmt.Sprintf("<database %d>", db), bucket: fmt.Sprintf("<bucket %d>", op.BucketID), field: fmt.Sprintf("<field %d>", expiring.FieldID)}
		if namer, ok := a.engines.(expireNames); ok {
			if database, bucket, field, found := namer.ExpireNames(db, op.BucketID, expiring.FieldID); found {
				named.database, named.bucket, named.field = database, bucket, field
			}
		}
		return named, nil
	}
	return expiringStore{}, nil
}

// applyMany writes a push many or put many into the apply's batch: per element in index order the
// aggregate delta (minus the element it replaces, plus the new one) and, for an expiring queue, its
// expiry entry at its own position; the elements themselves through the field store's many forms,
// which read the instance state once. The order is the dry run's (CheckAggregatesInOrder).
func (a *DocumentApplier) applyMany(write store.FieldWrite, ref store.FieldRef, shape verbShape, many manyArg, agg *store.AggregateBatch, rec AppliedRecord) error {
	switch shape {
	case shapeElements:
		for _, element := range many.Elements {
			if err := aggAdd(agg, element, 1); err != nil {
				return err
			}
		}
		first, err := store.FieldPushMany(write, ref, many.Elements)
		if err != nil {
			return err
		}
		if item, expires := expireItemFor(rec.Op, ref.FieldID); expires {
			for i, element := range many.Elements {
				if err := setElementExpiry(write.Batch, rec, item, first+uint64(i), element); err != nil {
					return err
				}
			}
		}
		return nil
	case shapeHeapElements:
		for _, entry := range many.Heap {
			if err := replaceDelta(agg, entry.Element, func() ([]byte, bool, error) {
				return heapElementAt(write.Snap, ref, entry.Priority, entry.EntryID)
			}); err != nil {
				return err
			}
		}
		return store.FieldHeapPushMany(write, ref, many.Heap)
	case shapeKeyedElements:
		for _, element := range many.Keyed {
			if err := replaceDelta(agg, element.Element, func() ([]byte, bool, error) {
				return store.FieldGet(write.Snap, ref, element.Key)
			}); err != nil {
				return err
			}
		}
		return store.FieldPutMany(write, ref, many.Keyed)
	}
	return fmt.Errorf("store verb arg shape %d is not a many-element shape", shape)
}

// replaceDelta moves agg by an element that replaces what previous reads, if anything: minus the
// old, plus the new. With no aggregates nothing is read.
func replaceDelta(agg *store.AggregateBatch, element []byte, previous func() ([]byte, bool, error)) error {
	if agg == nil {
		return nil
	}
	old, found, err := previous()
	if err != nil {
		return fmt.Errorf("reading the element a write replaces: %w", err)
	}
	if found {
		if err := aggAdd(agg, old, -1); err != nil {
			return err
		}
	}
	return aggAdd(agg, element, 1)
}
