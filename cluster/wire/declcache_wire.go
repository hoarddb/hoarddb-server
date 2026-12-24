package wire

import (
	"context"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// ErrBucketDropping is a refetch that found the bucket's declaration in the dropping state:
// a write to it is refused BUCKET_DROPPING, not SCHEMA_NOT_CURRENT.
var ErrBucketDropping = errors.New("bucket is being dropped")

// refetchCode is the refusal a failed Refetch stands for: a bucket the ring does not know
// is NOT_FOUND and a dropping one BUCKET_DROPPING, each of which the developer fixes
// differently from an unreachable ring (DECL_UNAVAILABLE).
func refetchCode(err error) cluster.Code {
	switch {
	case errors.Is(err, ErrBucketNotFound):
		return cluster.CodeNotFound
	case errors.Is(err, ErrBucketDropping):
		return cluster.CodeBucketDropping
	}
	var refusal *cluster.Error
	if errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable {
		// The declaration's owner could not say the document is absent (BUG-0981): the code a
		// driver retries, not the DECL_UNAVAILABLE of an owner that did not answer at all.
		return cluster.CodeUnavailable
	}
	return cluster.CodeDeclUnavailable
}

// codedLookupError is a failed bucket lookup on the entry node: the text names the fix, the code
// (refetchCode) is the class a driver retries or reports by, and Unwrap keeps the sentinel
// (ErrBucketNotFound, ErrDeclUnavailable) matchable by errors.Is.
type codedLookupError struct {
	refusal *cluster.Error
	cause   error
}

func (e *codedLookupError) Error() string { return e.refusal.Message }

// Unwrap exposes the refusal (for errors.As) and the cause (for errors.Is).
func (e *codedLookupError) Unwrap() []error { return []error{e.refusal, e.cause} }

// codedLookup gives a failed declaration read or lookup the code refetchCode names, keeping its
// text. Without it the ring wire answers the bare sentinel as UNAVAILABLE, and a driver cannot
// tell an unreachable declaration from any other failure.
func codedLookup(failed error) error {
	if refusal, silent := silentHolderRefusal(failed); silent {
		// The holder did not answer: its refusal already says what could not be read and where it
		// is stored, and the caller's own prefix would only bury the member's name (BUG-1042).
		return &codedLookupError{refusal: refusal, cause: failed}
	}
	return &codedLookupError{refusal: &cluster.Error{Code: refetchCode(failed), Message: failed.Error()}, cause: failed}
}

// CacheSchema is the Schema the owner path reads: the declaration cache behind a Fetcher. The
// owner's section calls View, which does no I/O; the one transparent re-admission calls
// Refetch outside the section, which is the fill that makes a cold owner fetch instead of
// refusing a forwarded write.
type CacheSchema struct{ fetcher *Fetcher }

// NewCacheSchema returns the Schema over fetcher.
func NewCacheSchema(fetcher *Fetcher) *CacheSchema { return &CacheSchema{fetcher: fetcher} }

var _ Schema = (*CacheSchema)(nil)

// View reads the cache without I/O. A stale entry is returned as it is, with its old Seen, so
// the fence can tell "the database moved" from "never fetched"; nothing is ever Missing,
// because an absent bucket is not cached.
func (s *CacheSchema) View(db, bucketID uint64) SchemaView {
	published := s.fetcher.cfg.Published(db)
	if bucketID == machine.SystemBucketID {
		return SchemaView{Present: true, Decl: machine.SystemDeclaration(), Seen: published, Published: published}
	}
	entry, ok := s.fetcher.peekByID(db, bucketID)
	if !ok {
		return SchemaView{Published: published}
	}
	return SchemaView{Present: true, Decl: entry.Decl, Name: entry.Name, Seen: entry.Seen, Published: published, Stale: entry.Seen < published}
}

// Refetch fills the cache for a bucket id from the ring. A stale entry already knows its name;
// a cold one reads the reverse-index document first. A bucket that does not exist caches
// nothing and returns ErrBucketNotFound; one that is dropping returns ErrBucketDropping,
// so the owner path can tell them from a failed read, which is ErrDeclUnavailable.
func (s *CacheSchema) Refetch(ctx context.Context, db, bucketID uint64) error {
	if bucketID == machine.SystemBucketID {
		return nil
	}
	published := s.fetcher.cfg.Published(db)
	name, found, err := s.nameOf(ctx, db, bucketID)
	if err != nil {
		return fmt.Errorf("refetching bucket id %d: %w", bucketID, err)
	}
	if !found {
		return errReverseMissing(db, bucketID)
	}
	for range refetchAttempts {
		entry, err := s.fetcher.Lookup(ctx, db, name, published)
		if err != nil {
			return fmt.Errorf("refetching bucket %q: %w", name, err)
		}
		if entry.Decl.State == machine.StateDropping {
			return fmt.Errorf("bucket %q is being dropped: %w", name, ErrBucketDropping)
		}
		// The cache keeps a fetch only when the database's schema_version did not move while
		// it ran, so after a bump of any bucket in the database the entry just read is not in
		// the cache. Reporting success then would send the caller's one re-admission to an
		// empty cache, which the fence refuses as SCHEMA_NOT_CURRENT (BUG-0999): read again
		// at the version now in force.
		current := s.fetcher.cfg.Published(db)
		if current == published {
			return nil
		}
		published = current
	}
	return fmt.Errorf("%w: the schema_version of database %d moved during each of %d reads of the declaration of bucket %q, so none could be kept", ErrDeclUnavailable, db, refetchAttempts, name)
}

// nameOf is the name of bucketID: from the cache, else from its reverse-index document; found is false
// when no document names the id.
func (s *CacheSchema) nameOf(ctx context.Context, db, bucketID uint64) (name string, found bool, err error) {
	if entry, ok := s.fetcher.peekByID(db, bucketID); ok {
		return entry.Name, true, nil
	}
	return s.fetcher.readName(ctx, db, bucketID)
}

// nameInSection is nameOf for a caller that holds a pair's lock (DeclarationRead.InPairSection).
func (s *CacheSchema) nameInSection(ctx context.Context, db, bucketID uint64) (name string, found bool, err error) {
	if entry, ok := s.fetcher.peekByID(db, bucketID); ok {
		return entry.Name, true, nil
	}
	return s.fetcher.readNameInSection(ctx, db, bucketID)
}

// errReverseMissing is the error of a bucket id that no reverse-index document names.
func errReverseMissing(db, bucketID uint64) error {
	return fmt.Errorf("bucket id %d is not declared in database %d: %w: %w", bucketID, db, ErrReverseMissing, ErrBucketNotFound)
}

// ReadOnce reads the declaration of a bucket id from its owner and returns it without caching it: the
// plain sub-kind 1 read, no flight, no wait, no vouch. It is the read of a caller that holds a pair's
// lock (the apply, check 6a, the boot replay), which must not wait for a bump's pass or for another pair
// and cannot ask for the vouched read: the declaration may live in the very pair it holds, which
// PairSet.With does not re-enter. Nothing it reads may be tagged with a version, so nothing is stored;
// its errors are Refetch's, so the drop proof of BUG-0760 and BUG-0771 reads them as it always did.
// Both of its keyed reads say they run under a pair's lock, so a miss of this node's own store never
// asks the Handoff, whose lock is held while pair locks are taken (BUG-1332).
func (s *CacheSchema) ReadOnce(ctx context.Context, db, bucketID uint64) (SchemaView, error) {
	if bucketID == machine.SystemBucketID {
		published := s.fetcher.cfg.Published(db)
		return SchemaView{Present: true, Decl: machine.SystemDeclaration(), Seen: published, Published: published}, nil
	}
	name, found, err := s.nameInSection(ctx, db, bucketID)
	if err != nil {
		return SchemaView{}, fmt.Errorf("reading bucket id %d once: %w", bucketID, err)
	}
	if !found {
		return SchemaView{}, errReverseMissing(db, bucketID)
	}
	entry, err := s.fetcher.fetchInSection(ctx, db, name)
	if err != nil {
		return SchemaView{}, fmt.Errorf("reading bucket %q once: %w", name, err)
	}
	if entry.Decl.State == machine.StateDropping {
		return SchemaView{}, fmt.Errorf("bucket %q is being dropped: %w", name, ErrBucketDropping)
	}
	published := s.fetcher.cfg.Published(db)
	return SchemaView{Present: true, Decl: entry.Decl, Name: name, Seen: published, Published: published}, nil
}

// refetchAttempts bounds the reads one Refetch makes when bumps of the database keep
// overtaking them. A bump is one alter or drop of a bucket, so more than a few in the time
// of as many keyed reads is a burst of schema changes, and the caller is told to retry.
const refetchAttempts = 4
