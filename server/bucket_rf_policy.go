package server

import (
	"errors"
	"fmt"
	"strings"
)

// The refusal of a name over the length limit (name_limit.go) is asked from
// here too, as createShapeRefusal: like the factor refusals it must be settled
// before the create is logged, and this is the one place both the owner and a
// node that does not route already ask. The file keeps its name so that
// write_path.go, which calls bucketRFPrecheck, is not edited; a rename to
// createPrecheck belongs after the join-freeze and create-beside-copy changes merge
// (catalog GC build SA-5).
//
// Every refusal about a per-bucket replication factor lives in this file, and
// every one is a question about the cluster's shape at the moment a create is
// accepted. So each is asked exactly once, before the create is logged: by the
// bucket's owner in Cluster.applyAsOwner, beside the unique-index precheck whose
// property it shares ("nothing is appended, applied or shipped for it"), and by
// Server.fencedDispatch for a node that does not route. Not by the create
// handler: a handler runs on a replica applying the owner's entry and on a WAL
// replay, both after the create committed, and a refusal there is either
// acknowledged as if it were an apply (a replica) or turned into a bucket the
// client was told was refused (a replay that has to be let through). Review F-3.

// errCreateInputRefused is the cause of a create refused for input its caller
// can fix: a name the server will not take, or a replication factor it cannot
// place. codeFor answers it INVALID_ARGUMENT (BUG-0665).
var errCreateInputRefused = errors.New("create input refused")

// errRFStandalone refuses a factor above one on a server that has no cluster. A
// server with no seed nodes and a factor of 1 has no write-ahead log and no
// cluster and cannot acquire either without a restart; storing the factor for
// later would leave a catalog a later reader will believe.
func errRFStandalone(bucket string, factor int) error {
	return &sentencedError{cause: errCreateInputRefused, message: fmt.Sprintf("bucket %q asks for replication_factor %d, but this server is running standalone: it has no write-ahead log and no cluster to place a second copy on, "+
		"so it keeps one copy of every bucket and cannot grant a factor above one. Replication needs a cluster of nodes; the replication page of the user docs describes how one is formed. "+
		"To create the bucket here anyway, leave replication_factor out",
		bucket, factor)}
}

// keepsOneCopyOnly reports whether factor asks for more copies than this server
// keeps: the legacy core has no cluster to place a second copy on, so any
// factor above one. A negative factor is malformed and createBucketLocked
// refuses it at every depth.
func keepsOneCopyOnly(factor int) bool {
	return factor > 1
}

// checkBucketRF is the shape policy for a create: nil when the request declares
// no factor or one copy.
func (s *Server) checkBucketRF(req CreateBucketRequest) error {
	if keepsOneCopyOnly(req.ReplicationFactor) {
		return errRFStandalone(req.Name, req.ReplicationFactor)
	}
	return nil
}

// createShapeRefusal is every refusal a create gets before it is logged: a name
// over the length limit, then a replication factor the cluster cannot honour.
func (s *Server) createShapeRefusal(req CreateBucketRequest) error {
	if err := checkNamePair(req.Database, req.Name); err != nil {
		return err
	}
	if err := createNameRefusal(req); err != nil {
		return err
	}
	return s.checkBucketRF(req)
}

// warnUnhonourableFactors says, once, at the end of LoadCatalog, that a
// standalone server holds buckets whose declared factor it cannot honour: how
// many, and at most ten names, because a warning per bucket is a line per bucket
// at 10^6 buckets.
func (s *Server) warnUnhonourableFactors(entries []catalogEntry) {
	const named = 10
	count := 0
	names := make([]string, 0, named)
	for _, entry := range entries {
		if entry.ReplicationFactor <= 1 {
			continue
		}
		count++
		if len(names) < named {
			names = append(names, entry.database+"."+entry.bucket)
		}
	}
	if count == 0 {
		return
	}
	s.logger.Warn("this server is standalone and cannot keep the replication factor these buckets declare: it holds one copy of each. "+
		"The declared factors are kept and take effect if this data directory is served by a cluster (the replication page of the user docs)",
		"buckets", count, "first", strings.Join(names, ", "))
}
