package dumpcheck

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// Seeder fills one database with the population the release gate compares: every scalar
// type, unusual ids, all six store fields with aggregates, a store past one list page, a
// link, empty, field-less and store-only buckets, expiry in the future, and enough
// documents to page across every member. It is the review's population
// (dump-complete-review-2026-11-23, seed/main.go), cut to what a 1.1.0 server stores and a
// dump must carry; the queue leases and the accounts are dispatches B and C.
type Seeder struct {
	Client   *ringclient.Client
	Database string
	// Copies is the database's number of copies.
	Copies int32
	// Documents is how many documents the Big bucket holds.
	Documents int
	// Log receives one line per refused write, which is not a failure: the server decides
	// what it stores, and the oracle compares what both clusters hold.
	Log io.Writer
	// expect counts the documents each bucket holds once the seed is done.
	expect map[string]int
}

// errBlobAccepted is a blob write the ring accepted: a payload a dump does not carry.
var errBlobAccepted = errors.New("the ring accepted a write into a blobStore field, and dump format 2 does not carry blob payloads (the ring dump-complete spec section 3.3)")

// Seed writes the population and returns how many documents each bucket holds, by
// "<database>.<bucket>", sorted by name in Expectations. A create that fails stops it.
func (s *Seeder) Seed(ctx context.Context) (map[string]int, error) {
	s.expect = map[string]int{}
	if err := s.retry(ctx, func() error { _, err := s.Client.CreateDatabase(ctx, s.Database, s.Copies); return err }); err != nil {
		return nil, fmt.Errorf("creating database %s at %d copies: %w", s.Database, s.Copies, err)
	}
	for _, step := range []func(context.Context) error{s.scalars, s.ids, s.stores, s.shapes, s.expiry, s.big} {
		if err := step(ctx); err != nil {
			return nil, err
		}
	}
	return s.expect, nil
}

// Expectations renders the counts as "EXPECT <database>.<bucket> <n>" lines, sorted.
func Expectations(counts map[string]int) string {
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	var text strings.Builder
	for _, name := range names {
		fmt.Fprintf(&text, "EXPECT %s %d\n", name, counts[name])
	}
	return text.String()
}

func field(name, kind string) ringclient.FieldDecl {
	return ringclient.FieldDecl{Name: name, Type: kind}
}

func (s *Seeder) create(ctx context.Context, name string, fields ...ringclient.FieldDecl) error {
	if err := s.retry(ctx, func() error { _, err := s.Client.CreateBucket(ctx, s.Database, name, fields); return err }); err != nil {
		return fmt.Errorf("creating bucket %s.%s: %w", s.Database, name, err)
	}
	s.expect[s.Database+"."+name] += 0
	return nil
}

// insert writes one document; a refusal is logged and not counted.
func (s *Seeder) insert(ctx context.Context, bucket, id string, doc ringclient.Doc) bool {
	if err := s.retry(ctx, func() error { _, err := s.Client.Bucket(s.Database, bucket).Insert(ctx, id, doc); return err }); err != nil {
		s.refused(fmt.Sprintf("insert %s[%q]", bucket, shortened(id)), err)
		return false
	}
	s.expect[s.Database+"."+bucket]++
	return true
}

func (s *Seeder) refused(what string, err error) {
	text := err.Error()
	if len(text) > 240 {
		text = text[:240] + "..."
	}
	_, _ = fmt.Fprintf(s.Log, "REFUSED %s.%s: %s\n", s.Database, what, text)
}

// retryableRefusal reports whether err is a refusal decided before the write took effect: no quorum,
// a lapsed lease, or a node that drains before it stops.
func retryableRefusal(err error) bool {
	var refusal *ringclient.Error
	return errors.As(err, &refusal) && (refusal.Code == cluster.CodeNoQuorum || refusal.Code == cluster.CodeLeaseLapsed || refusal.Code == cluster.CodeStopping)
}

// retry runs one write again while the cluster refuses it before it took effect: a cluster that
// just formed, or a loaded host, refuses for a moment, and such a refusal applied nothing, so the
// write is safe to send again.
func (s *Seeder) retry(ctx context.Context, write func() error) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := write()
		if err == nil || !retryableRefusal(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func shortened(text string) string {
	if len(text) > 40 {
		return fmt.Sprintf("%s...(%d bytes)", text[:40], len(text))
	}
	return text
}

func (s *Seeder) scalars(ctx context.Context) error {
	if err := s.create(ctx, "Scalars", field("S", "string"), field("I32", "int32"), field("I", "int"), field("D", "double"),
		field("Dec", "decimal"), field("Num", "number"), field("B", "bool"), field("Dt", "datetime"), field("Ts", "bsontimestamp"),
		field("Bin", "binary"), field("U", "uuid"), field("Oid", "objectid"), field("Obj", "object"), field("Arr", "array"),
		field("Re", "regex"), field("Nul", "null"), field("Any", "any")); err != nil {
		return err
	}
	oid, _ := primitive.ObjectIDFromHex("507f1f77bcf86cd799439011")
	dec, _ := primitive.ParseDecimal128("1234567890.123456789012345678")
	uuid := primitive.Binary{Subtype: 4, Data: []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}}
	documents := map[string]ringclient.Doc{
		"full": {"S": "hello", "I32": int32(-7), "I": int64(1) << 40, "D": 3.25, "Dec": dec, "Num": int64(9), "B": true,
			"Dt": primitive.NewDateTimeFromTime(time.Date(2026, 11, 23, 1, 2, 3, 4e6, time.UTC)), "Ts": primitive.Timestamp{T: 77, I: 3},
			"Bin": primitive.Binary{Subtype: 0, Data: []byte{0, 255, 1, 254}}, "U": uuid, "Oid": oid,
			"Obj": bson.D{{Key: "z", Value: int32(1)}, {Key: "a", Value: bson.D{{Key: "deep", Value: bson.A{int32(1), "two", nil}}}}},
			"Arr": bson.A{int32(1), int64(2), 3.5, "four", bson.D{{Key: "five", Value: true}}, bson.A{}, nil},
			"Re":  primitive.Regex{Pattern: "^a.*$", Options: "im"}, "Nul": nil, "Any": "any-string"},
		"unset":           {},
		"int-min":         {"I32": int32(math.MinInt32), "I": int64(math.MinInt64)},
		"int-max":         {"I32": int32(math.MaxInt32), "I": int64(math.MaxInt64)},
		"double-nan":      {"D": math.Float64frombits(0x7ff8000000000123)},
		"double-negzero":  {"D": math.Copysign(0, -1), "Num": math.Inf(-1)},
		"unicode":         {"S": "Zoë 日本語 🦀 tab\tnl\n quote\" back\\ "},
		"string-nul":      {"S": "a\x00b"},
		"bin-user":        {"Bin": primitive.Binary{Subtype: 0x80, Data: []byte{9, 8, 7}}},
		"obj-odd-keys":    {"Obj": bson.D{{Key: "", Value: 1}, {Key: "a.b", Value: 2}, {Key: "$x", Value: 3}, {Key: "dup", Value: 1}, {Key: "dup", Value: 2}}},
		"any-decimal":     {"Any": dec},
		"any-minkey":      {"Any": primitive.MinKey{}},
		"any-javascript":  {"Any": primitive.JavaScript("function(){}")},
		"any-codescope":   {"Any": primitive.CodeWithScope{Code: "x", Scope: bson.D{{Key: "x", Value: 1}}}},
		"dt-extremes":     {"Dt": primitive.DateTime(math.MinInt64), "Ts": primitive.Timestamp{T: math.MaxUint32, I: math.MaxUint32}},
		"string-64k":      {"S": strings.Repeat("x", 65536)},
		"number-int32":    {"Num": int32(5)},
		"number-double":   {"Num": 5.0},
		"number-decimal":  {"Num": dec},
		"empties":         {"S": "", "Bin": primitive.Binary{}, "Obj": bson.D{}, "Arr": bson.A{}},
		"bool-false-only": {"B": false},
	}
	for id, doc := range documents {
		s.insert(ctx, "Scalars", id, doc)
	}
	if err := s.retry(ctx, func() error {
		_, err := s.Client.Bucket(s.Database, "Scalars").Update(ctx, "full", ringclient.Update{Set: bson.D{{Key: "Any", Value: bson.D{{Key: "updated", Value: true}}}}})
		return err
	}); err != nil {
		s.refused("update Scalars[full]", err)
	}
	return nil
}

func (s *Seeder) ids(ctx context.Context) error {
	if err := s.create(ctx, "Ids", field("V", "string")); err != nil {
		return err
	}
	ids := []string{" ", "a b", "a/b", "a\\b", "a\x00b", "\x00", "\x01\x02\x1b[31m", "ünï", "日本", "🦀", "é", "é",
		"'q\"", "line\nbreak", ".", "$", "_id_", "507f1f77bcf86cd799439011", "42", "true", "a", "A", strings.Repeat("k", 255), strings.Repeat("k", 1024)}
	for index, id := range ids {
		s.insert(ctx, "Ids", id, ringclient.Doc{"V": fmt.Sprintf("id-case-%d", index)})
	}
	return nil
}

// storeElement is an element every aggregate of the Stores bucket can count.
func storeElement(index int) bson.D {
	return bson.D{{Key: "n", Value: int32(index)}, {Key: "Amount", Value: int64(index * 10)},
		{Key: "Currency", Value: []string{"EUR", "USD", "JPY"}[index%3]}, {Key: "Category", Value: []string{"food", "rent"}[index%2]},
		{Key: "Price", Value: float64(index) + 0.5}}
}

func (s *Seeder) stores(ctx context.Context) error {
	if err := s.retry(ctx, func() error {
		_, err := s.Client.CreateBucket(ctx, s.Database, "Stores", []ringclient.FieldDecl{
			field("Name", "string"), field("Q", "fifoStore"), field("S", "lifoStore"), field("H", "hashStore"),
			{Name: "B", Type: "btreeStore", Aggregates: []ringclient.AggregateDecl{{Kind: "sum", Field: "Amount"}, {Kind: "sum by", Field: "Amount", By: "Currency"}, {Kind: "count by", By: "Category"}}},
			field("P", "heapStore"), field("D", "blobStore"),
			{Name: "QA", Type: "fifoStore", Aggregates: []ringclient.AggregateDecl{{Kind: "sum", Field: "Amount"}}},
			{Name: "HA", Type: "hashStore", Aggregates: []ringclient.AggregateDecl{{Kind: "sum", Field: "Price"}}},
		})
		return err
	}); err != nil {
		return fmt.Errorf("creating bucket %s.Stores: %w", s.Database, err)
	}
	s.expect[s.Database+".Stores"] += 0
	stores := s.Client.Bucket(s.Database, "Stores")
	for _, id := range []string{"small", "nostore", "paged"} {
		s.insert(ctx, "Stores", id, ringclient.Doc{"Name": id})
	}
	var writes []error
	keep := func(err error) { writes = append(writes, err) }
	for index := range 5 {
		err := s.retry(ctx, func() error { _, err := stores.Push(ctx, "small", "Q", storeElement(index)); return err })
		keep(err)
		err = s.retry(ctx, func() error { _, err := stores.Push(ctx, "small", "S", storeElement(index)); return err })
		keep(err)
		err = s.retry(ctx, func() error { _, err := stores.Push(ctx, "small", "QA", storeElement(index)); return err })
		keep(err)
		err = s.retry(ctx, func() error {
			_, err := stores.Put(ctx, "small", "HA", fmt.Sprintf("k%d", index), storeElement(index))
			return err
		})
		keep(err)
	}
	for index, key := range []string{"plain", "with space", "ünï", "🦀", "a\x00b", "a/b", "Z", "a", "10", "9", "09", strings.Repeat("k", 1024)} {
		err := s.retry(ctx, func() error { _, err := stores.Put(ctx, "small", "H", key, storeElement(index)); return err })
		keep(err)
		err = s.retry(ctx, func() error { _, err := stores.Put(ctx, "small", "B", key, storeElement(index)); return err })
		keep(err)
	}
	err := s.retry(ctx, func() error {
		_, err := stores.Inc(ctx, "small", "H", "counter", map[string]any{"visits": 3})
		return err
	})
	keep(err)
	heap := []struct {
		id       string
		priority int64
	}{{"low", -5}, {"zero", 0}, {"tie-a", 7}, {"tie-b", 7}, {"max", math.MaxInt64}, {"twice", 1}, {"twice", 2}, {"ünï 🦀", 3}}
	for index, entry := range heap {
		err := s.retry(ctx, func() error {
			_, err := stores.PushHeap(ctx, "small", "P", entry.id, entry.priority, storeElement(index))
			return err
		})
		keep(err)
	}
	for index := range 1100 {
		err := s.retry(ctx, func() error { _, err := stores.Push(ctx, "paged", "Q", storeElement(index)); return err })
		keep(err)
		err = s.retry(ctx, func() error {
			_, err := stores.Put(ctx, "paged", "B", fmt.Sprintf("key-%05d", index*7919%1100), storeElement(index))
			return err
		})
		keep(err)
	}
	if err := errors.Join(writes...); err != nil {
		return fmt.Errorf("writing the store elements of %s.Stores: %w", s.Database, err)
	}
	if err := s.blobWritesAreRefused(ctx, stores); err != nil {
		return err
	}
	if err := s.retry(ctx, func() error {
		_, err := s.Client.CreateBucket(ctx, s.Database, "Room", []ringclient.FieldDecl{field("Name", "string"),
			{Name: "Members", Type: "hashStore", Of: "Stores"}, {Name: "Owner", Type: "string", Of: "Stores"}})
		return err
	}); err != nil {
		return fmt.Errorf("creating bucket %s.Room: %w", s.Database, err)
	}
	s.insert(ctx, "Room", "general", ringclient.Doc{"Name": "general", "Owner": "small"})
	if err := s.retry(ctx, func() error {
		_, err := s.Client.Bucket(s.Database, "Room").Put(ctx, "general", "Members", "small", bson.D{{Key: "since", Value: int32(2024)}})
		return err
	}); err != nil {
		return fmt.Errorf("putting into %s.Room.Members: %w", s.Database, err)
	}
	return nil
}

// blobWritesAreRefused tries every write the client offers on a blobStore field; one that is
// accepted would store a payload no dump carries.
func (s *Seeder) blobWritesAreRefused(ctx context.Context, stores *ringclient.Bucket) error {
	attempts := map[string]func() error{
		"push":     func() error { _, err := stores.Push(ctx, "small", "D", storeElement(0)); return err },
		"pushheap": func() error { _, err := stores.PushHeap(ctx, "small", "D", "e", 1, storeElement(0)); return err },
		"put":      func() error { _, err := stores.Put(ctx, "small", "D", "k", storeElement(0)); return err },
		"inc":      func() error { _, err := stores.Inc(ctx, "small", "D", "k", map[string]any{"n": 1}); return err },
	}
	for verb, attempt := range attempts {
		if attempt() == nil {
			return fmt.Errorf("%s into %s.Stores.D: %w", verb, s.Database, errBlobAccepted)
		}
	}
	return nil
}

func (s *Seeder) shapes(ctx context.Context) error {
	if err := s.create(ctx, "Empty", field("A", "string")); err != nil {
		return err
	}
	if err := s.create(ctx, "NoFields"); err != nil {
		return err
	}
	s.insert(ctx, "NoFields", "x", ringclient.Doc{})
	s.insert(ctx, "NoFields", "y", ringclient.Doc{})
	if err := s.create(ctx, "StoreOnly", field("Q", "fifoStore"), field("H", "hashStore")); err != nil {
		return err
	}
	s.insert(ctx, "StoreOnly", "only", ringclient.Doc{})
	s.insert(ctx, "StoreOnly", "bare", ringclient.Doc{})
	only := s.Client.Bucket(s.Database, "StoreOnly")
	if err := s.retry(ctx, func() error { _, err := only.Push(ctx, "only", "Q", bson.D{{Key: "a", Value: 1}}); return err }); err != nil {
		return fmt.Errorf("pushing into %s.StoreOnly.Q: %w", s.Database, err)
	}
	return nil
}

// expiry writes only times far in the future: an entity that expires between the reads of the
// two clusters would make the comparison depend on the clock.
func (s *Seeder) expiry(ctx context.Context) error {
	if err := s.retry(ctx, func() error {
		_, err := s.Client.CreateBucketExpiring(ctx, s.Database, "Sessions", "ExpiresAt", []ringclient.FieldDecl{field("User", "string"), field("ExpiresAt", "datetime")})
		return err
	}); err != nil {
		return fmt.Errorf("creating bucket %s.Sessions: %w", s.Database, err)
	}
	s.expect[s.Database+".Sessions"] += 0
	later := time.Now().Add(24 * time.Hour).Truncate(time.Second)
	s.insert(ctx, "Sessions", "in-a-day", ringclient.Doc{"User": "a", "ExpiresAt": primitive.NewDateTimeFromTime(later)})
	s.insert(ctx, "Sessions", "year-9999", ringclient.Doc{"User": "b", "ExpiresAt": primitive.NewDateTimeFromTime(time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC))})
	s.insert(ctx, "Sessions", "no-expiry", ringclient.Doc{"User": "c"})
	if err := s.retry(ctx, func() error {
		_, err := s.Client.CreateBucket(ctx, s.Database, "Device", []ringclient.FieldDecl{field("Name", "string"), {Name: "Log", Type: "fifoStore", ExpirePath: "ts"}})
		return err
	}); err != nil {
		return fmt.Errorf("creating bucket %s.Device: %w", s.Database, err)
	}
	s.insert(ctx, "Device", "d1", ringclient.Doc{"Name": "d1"})
	for _, which := range []string{"first", "second"} {
		if err := s.retry(ctx, func() error {
			_, err := s.Client.Bucket(s.Database, "Device").Push(ctx, "d1", "Log", bson.D{{Key: "which", Value: which}, {Key: "ts", Value: primitive.NewDateTimeFromTime(later)}})
			return err
		}); err != nil {
			return fmt.Errorf("pushing into %s.Device.Log: %w", s.Database, err)
		}
	}
	return nil
}

func (s *Seeder) big(ctx context.Context) error {
	if err := s.create(ctx, "Big", field("N", "int"), field("S", "string"), field("Q", "fifoStore")); err != nil {
		return err
	}
	big := s.Client.Bucket(s.Database, "Big")
	for index := range s.Documents {
		id := fmt.Sprintf("doc-%06d", index)
		if !s.insert(ctx, "Big", id, ringclient.Doc{"N": int64(index), "S": id}) {
			continue
		}
		if index%100 == 0 {
			if err := s.retry(ctx, func() error { _, err := big.Push(ctx, id, "Q", bson.D{{Key: "of", Value: int32(index)}}); return err }); err != nil {
				return fmt.Errorf("pushing into %s.Big[%s].Q: %w", s.Database, id, err)
			}
		}
	}
	return nil
}
