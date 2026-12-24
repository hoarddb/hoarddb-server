package wire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// MaxExpandFields bounds the expansions one call names: a call takes at most 8, so
// one request reads at most 8 far buckets.
const MaxExpandFields = 8

// ringMaxOptionsTrailer bounds a read options trailer, its 2-byte length included.
const ringMaxOptionsTrailer = 4096

// RingExpandSpec names one expansion of a read. Field is the scalar field whose value is
// the far id; on a store list it is empty, because the element keys are the ids. Database
// and Bucket name the far bucket and are both empty when the declaration names the
// reference itself. Fields projects the far document (nil: every scalar). Where is a BSON
// document of equalities on the far document's declared scalars, or nil.
type RingExpandSpec struct {
	Field, Database, Bucket string
	Fields                  []string
	Where                   []byte
}

// RingReadOptions is what a read carries besides its class form: Local asks the owner to
// answer from its own copy, Expand names the fields to read from a far bucket, and Snapshot
// names the dump session whose snapshot answers.
type RingReadOptions struct {
	Local  bool
	Expand []RingExpandSpec
	// Snapshot is the dump session the read goes through, all zeros for none.
	Snapshot [16]byte
}

// Empty reports whether o names nothing, which is the request with no trailer at all.
func (o RingReadOptions) Empty() bool {
	return !o.Local && len(o.Expand) == 0 && !o.Pinned()
}

// Pinned reports whether the read goes through a dump snapshot.
func (o RingReadOptions) Pinned() bool {
	return o.Snapshot != [16]byte{}
}

// ringExpandDoc is the wire form of one RingExpandSpec. It is also the expand member of a
// list request, so both carry one document.
type ringExpandDoc struct {
	Field    string   `bson:"field,omitempty"`
	Database string   `bson:"database,omitempty"`
	Bucket   string   `bson:"bucket,omitempty"`
	Fields   []string `bson:"fields,omitempty"`
	Where    bson.Raw `bson:"where,omitempty"`
}

// ringOptionsDoc is the trailer document. Its members are the list request's own last three,
// in the same order, so one decoder reads both.
type ringOptionsDoc struct {
	Local    bool            `bson:"local,omitempty"`
	Expand   []ringExpandDoc `bson:"expand,omitempty"`
	Snapshot []byte          `bson:"snapshot,omitempty"`
}

func ringExpandDocsOf(specs []RingExpandSpec) []ringExpandDoc {
	if len(specs) == 0 {
		return nil
	}
	docs := make([]ringExpandDoc, len(specs))
	for i, spec := range specs {
		docs[i] = ringExpandDoc{Field: spec.Field, Database: spec.Database, Bucket: spec.Bucket, Fields: spec.Fields, Where: spec.Where}
	}
	return docs
}

func ringExpandSpecsOf(docs []ringExpandDoc) []RingExpandSpec {
	if len(docs) == 0 {
		return nil
	}
	specs := make([]RingExpandSpec, len(docs))
	for i, doc := range docs {
		specs[i] = RingExpandSpec{Field: doc.Field, Database: doc.Database, Bucket: doc.Bucket, Fields: doc.Fields, Where: doc.Where}
	}
	return specs
}

func ringOptionsDocOf(o RingReadOptions) ringOptionsDoc {
	return ringOptionsDoc{Local: o.Local, Expand: ringExpandDocsOf(o.Expand), Snapshot: snapshotMemberOf(o.Snapshot)}
}

func ringReadOptionsOf(doc ringOptionsDoc) RingReadOptions {
	return RingReadOptions{Local: doc.Local, Expand: ringExpandSpecsOf(doc.Expand), Snapshot: snapshotIDOf(doc.Snapshot)}
}

// snapshotMemberOf is the wire value of a session id: absent when it is all zeros.
func snapshotMemberOf(id [16]byte) []byte {
	if id == ([16]byte{}) {
		return nil
	}
	return id[:]
}

// snapshotIDOf is the session id of a member checkSnapshotMember accepted.
func snapshotIDOf(member []byte) [16]byte {
	var id [16]byte
	copy(id[:], member)
	return id
}

// checkSnapshotMember refuses a snapshot member of a trailer or a list request that is not 16
// bytes of binary subtype 0 other than all zeros, naming the member, before the document is
// unpacked: the unpacking would take any binary subtype and any length.
func checkSnapshotMember(raw []byte, what string) error {
	value, err := bson.Raw(raw).LookupErr("snapshot")
	if err != nil {
		return nil
	}
	subtype, id, isBinary := value.BinaryOK()
	switch {
	case !isBinary:
		return ringRefusal("the snapshot member of %s is a %s and must be the 16-byte binary session id dump_open returned. Send that id, or leave snapshot out", what, value.Type)
	case subtype != 0:
		return ringRefusal("the snapshot member of %s is binary subtype %d and must be subtype 0. Send the 16-byte session id dump_open returned, or leave snapshot out", what, subtype)
	case len(id) != 16:
		return ringRefusal("the snapshot member of %s is %d bytes and a session id is 16. Send the id dump_open returned, or leave snapshot out", what, len(id))
	case snapshotIDOf(id) == ([16]byte{}):
		return ringRefusal("the snapshot member of %s is all zeros, which no dump_open returns; leave snapshot out for a read that is not part of a dump", what)
	}
	return nil
}

// snapshotWithLocalOrExpand: a read through a dump snapshot cannot also ask for local or
// expand.
func snapshotWithLocalOrExpand() error {
	return ringRefusal("a read through a dump snapshot cannot also ask for local or expand: the snapshot is held by each slot's owner only, and an expansion would read another bucket from another moment. Nothing was read. Drop local and expand, or drop the snapshot.")
}

// snapshotUnserved: a verb that does not read through a dump snapshot.
func snapshotUnserved(verb string) error {
	return ringRefusal("%s cannot read through a dump snapshot: only list, get, get_fields, store list and store count can. Nothing was read. Send it without the snapshot.", verb)
}

func checkRingExpandSpec(index int, spec RingExpandSpec) error {
	switch {
	case spec.Database != "" && spec.Bucket == "":
		return ringRefusal("expand[%d] names database %q and no bucket. Name the bucket with it, or leave both empty and expand the field the declaration names as a reference", index, spec.Database)
	case spec.Bucket != "" && spec.Database != "":
		if err := checkRingBucketName(spec.Database, spec.Bucket); err != nil {
			return err
		}
	case len(spec.Bucket) > ringMaxName:
		return ringRefusal("expand[%d] names a bucket of %d bytes and a bucket name is at most %d", index, len(spec.Bucket), ringMaxName)
	}
	if spec.Field != "" {
		if err := checkFieldNames(fmt.Sprintf("expand[%d].field", index), []string{spec.Field}); err != nil {
			return err
		}
	}
	if spec.Fields != nil && len(spec.Fields) == 0 {
		return ringRefusal("expand[%d].fields is empty, and an empty list has no encoding: it would arrive as every scalar field. Leave fields out for every field, or name the ones you want", index)
	}
	if spec.Fields != nil {
		if err := checkFieldNames(fmt.Sprintf("expand[%d].fields", index), spec.Fields); err != nil {
			return err
		}
	}
	return checkRingFilter(spec.Where)
}

// checkRingReadOptions holds the options to what a trailer can carry: at most MaxExpandFields
// specs, a database only with its bucket, and a where that is one filter document.
func checkRingReadOptions(o RingReadOptions) error {
	if o.Pinned() && (o.Local || len(o.Expand) > 0) {
		return snapshotWithLocalOrExpand()
	}
	if len(o.Expand) > MaxExpandFields {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondExpandTooMany, map[string]string{"n": strconv.Itoa(len(o.Expand))})}
	}
	for index, spec := range o.Expand {
		if err := checkRingExpandSpec(index, spec); err != nil {
			return err
		}
	}
	return nil
}

func ringClassCarriesOptions(class byte) bool {
	return class == RingClassGet || class == RingClassStoreList || class == RingClassGetFields
}

// ringClassTakesSnapshot reports whether a keyed read class reads through a dump snapshot: the
// classes that carry options, and a store count, whose trailer holds the snapshot alone.
func ringClassTakesSnapshot(class byte) bool {
	return ringClassCarriesOptions(class) || class == RingClassStoreCount
}

// EncodeRingReadOptions returns the trailer [len:2 BE][BSON document], or nil when o is
// empty. It refuses more than MaxExpandFields specs with CondExpandTooMany, a spec with a
// Database and no Bucket, and a trailer over 4096 bytes.
func EncodeRingReadOptions(o RingReadOptions) ([]byte, error) {
	if o.Empty() {
		return nil, nil
	}
	if err := checkRingReadOptions(o); err != nil {
		return nil, err
	}
	raw, err := bson.Marshal(ringOptionsDocOf(o))
	if err != nil {
		return nil, fmt.Errorf("encoding the read options trailer: %w", err)
	}
	if 2+len(raw) > ringMaxOptionsTrailer {
		return nil, ringRefusal("the read options trailer is %d bytes and at most %d are taken. Drop local, expand and snapshot, or ask for fewer fields", 2+len(raw), ringMaxOptionsTrailer)
	}
	out := binary.BigEndian.AppendUint16(nil, uint16(len(raw)))
	return append(out, raw...), nil
}

// DecodeRingReadOptions parses a trailer and reports the bytes it used. It refuses a length
// that lies, a document that does not re-encode to itself, and any member it does not know.
func DecodeRingReadOptions(tail []byte) (RingReadOptions, int, error) {
	if len(tail) == 0 {
		return RingReadOptions{}, 0, nil
	}
	if len(tail) < 2 {
		return RingReadOptions{}, 0, ringRefusal("a read options trailer after the last field is a 2-byte length and a BSON document, and %d bytes remain. Drop local, expand and snapshot (the fields names of a get_fields end before it)", len(tail))
	}
	size := int(binary.BigEndian.Uint16(tail))
	if 2+size > ringMaxOptionsTrailer {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer claims %d bytes and at most %d are taken. Drop local, expand and snapshot, or ask for fewer fields", size, ringMaxOptionsTrailer-2)
	}
	if size > len(tail)-2 {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer claims %d bytes and %d follow its length. Drop local, expand and snapshot", size, len(tail)-2)
	}
	raw := tail[2 : 2+size]
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringListDepth + 1, Size: ringMaxOptionsTrailer}); err != nil {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer is not a valid BSON document: %v. Send local, expand and snapshot only", err)
	}
	if err := checkSnapshotMember(raw, "the read options trailer"); err != nil {
		return RingReadOptions{}, 0, err
	}
	var doc ringOptionsDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer is not the document of local, expand and snapshot (local as a bool, expand as an array of field, database, bucket, fields and where, snapshot as 16 bytes of binary): %v. Drop local, expand and snapshot", err)
	}
	options := ringReadOptionsOf(doc)
	if options.Empty() {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer is present and names none of local, expand and snapshot; leave the trailer off, as an empty one has no encoding. Drop local, expand and snapshot")
	}
	if err := checkRingReadOptions(options); err != nil {
		return RingReadOptions{}, 0, err
	}
	again, err := bson.Marshal(ringOptionsDocOf(options))
	if err != nil {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer holds a value that cannot be read back: %v. Drop local, expand and snapshot", err)
	}
	if !bytes.Equal(again, raw) {
		return RingReadOptions{}, 0, ringRefusal("the read options trailer does not have the layout of local, expand and snapshot (members in order, none duplicated or extra, absent rather than false or empty). Drop local, expand and snapshot")
	}
	return options, 2 + size, nil
}
