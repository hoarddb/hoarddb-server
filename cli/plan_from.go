package cli

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
)

// planDatabaseSource is every ring call `hoarddb plan --from` makes. It has no
// method that reads a document, so the rule that --from reads declarations and
// never documents (spec section 4.4) is enforced by the type, and a test can
// answer it without a server and list what was asked.
type planDatabaseSource interface {
	// ShowBuckets is one page of the buckets of database. The server reads the
	// listing from every owner of a slot, so a cluster of several members answers
	// with all of its buckets, not with the ones the dialled member owns.
	ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error)
	// CountDocuments is how many documents a bucket holds. The server walks every
	// document of the bucket to answer, so only --count asks.
	CountDocuments(ctx context.Context, database, bucket string) (int64, error)
	// DescribeBucket is the declaration in force of one bucket.
	DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error)
}

// ringPlanSource is the ring itself: one client, one line per method.
type ringPlanSource struct {
	client *ring.Client
}

// ShowBuckets is one page of the buckets of database.
func (s ringPlanSource) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	return s.client.ShowBuckets(ctx, database, page)
}

// CountDocuments counts the documents of a bucket.
func (s ringPlanSource) CountDocuments(ctx context.Context, database, bucket string) (int64, error) {
	return s.client.Bucket(database, bucket).Count(ctx, nil)
}

// DescribeBucket reads the declaration in force.
func (s ringPlanSource) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	return s.client.DescribeBucket(ctx, database, bucket)
}

// planBucketIDField is the id member of a bucket's field table; the model names
// it _id, as a document dump does.
const planBucketIDField = "_id_"

// planStoreWords are the declared words that are stores, not scalars.
var planStoreWords = []string{"fifoStore", "lifoStore", "hashStore", "btreeStore", "heapStore", "blobStore"}

// planFromRequest is what a --from run reads. Count asks for one count per bucket,
// and Notice is where the run says first that it will walk each bucket.
type planFromRequest struct {
	Database   string
	MaxBuckets int
	Count      bool
	Notice     io.Writer
}

// planModelFromDatabase builds the model of an existing database from its
// declarations. It reads the buckets and one declaration for each. The model
// carries no array length, because declarations hold none, and no document count
// unless request.Count asks for one: the plan then prints the cost table's counts
// as 0 and says why.
//
// It reads through one member and gets the whole database: show buckets is read
// from every owner of a slot (BUG-0765) and describe reads the declaration's own
// owner, so a cluster of several members needs no special case.
func planModelFromDatabase(ctx context.Context, source planDatabaseSource, request planFromRequest) (*PlanModel, error) {
	database, maxBuckets := request.Database, request.MaxBuckets
	buckets, err := planListBuckets(ctx, source, database)
	if err != nil {
		return nil, err
	}
	if len(buckets) > maxBuckets {
		return nil, refuse(fmt.Sprintf("database %q holds %d buckets, more than --max-buckets %d", database, len(buckets), maxBuckets),
			fmt.Sprintf("Run it again with --max-buckets %d if you want a plan over all of them", len(buckets)))
	}
	model := &PlanModel{Version: PlanModelVersion, Source: "database", App: database, Counted: request.Count}
	if request.Count {
		say(request.Notice, "--count walks every document of each of the %d buckets of %s to count it; this can take a while on a large database\n", len(buckets), database)
	}
	known := make(map[string]bool, len(buckets))
	for _, name := range buckets {
		known[name] = true
	}
	for _, name := range buckets {
		declaration, err := source.DescribeBucket(ctx, database, name)
		if err != nil {
			return nil, fmt.Errorf("describing bucket %q in database %q: %w", name, database, err)
		}
		kind := planKindFromDeclaration(name, declaration, known)
		if request.Count {
			documents, err := source.CountDocuments(ctx, database, name)
			if err != nil {
				return nil, fmt.Errorf("counting bucket %q in database %q: %w", name, database, err)
			}
			kind.Documents, kind.Sampled = documents, documents
		}
		model.Kinds = append(model.Kinds, kind)
	}
	return model, nil
}

// planListBuckets pages ShowBuckets and returns the names of the buckets that are
// not leaving, sorted so two runs read the same model.
func planListBuckets(ctx context.Context, source planDatabaseSource, database string) ([]string, error) {
	var names []string
	var cursor []byte
	for {
		page, err := source.ShowBuckets(ctx, database, ring.PageRequest{Cursor: cursor})
		if err != nil {
			return nil, fmt.Errorf("listing the buckets of database %q: %w", database, err)
		}
		for _, bucket := range page.Buckets {
			if bucket.State != dumpBucketDroppingState {
				names = append(names, bucket.Name)
			}
		}
		if !page.More {
			slices.Sort(names)
			return names, nil
		}
		cursor = page.Cursor
	}
}

// planKindFromDeclaration is one bucket as a kind: every declared field is
// present in every document (a declaration says so), a field of a bucket's ids
// is a reference, and a store field is a field that holds documents of its own.
func planKindFromDeclaration(name string, declaration ring.BucketInfo, known map[string]bool) ModelKind {
	kind := ModelKind{Name: name, Fields: []ModelField{{Name: "_id", Type: "string", PresentPermille: 1000, DistinctPermille: 1000}}}
	for _, field := range declaration.Fields {
		if field.Name == planBucketIDField {
			continue
		}
		modelField := ModelField{Name: field.Name, Type: field.Type, PresentPermille: 1000}
		if slices.Contains(planStoreWords, field.Type) {
			modelField.Array = &ModelArray{ElemIsDocument: true}
		}
		if target := planSameDatabaseBucket(field.Of, declaration.Database); target != "" && known[target] {
			modelField.Ref = &ModelRef{To: target, ResolvePermille: 1000}
		}
		kind.Fields = append(kind.Fields, modelField)
	}
	return kind
}

// planSameDatabaseBucket reduces a field's Of ("<Bucket>" or "<Database>.<Bucket>")
// to a bucket name in database, or "" when it names another database's bucket.
func planSameDatabaseBucket(of, database string) string {
	if owner, bucket, qualified := strings.Cut(of, "."); qualified {
		if owner != database {
			return ""
		}
		return bucket
	}
	return of
}
