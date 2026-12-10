package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/hoarddb/hoarddb-server/store"
)

// The lineage of a copy (replication spec §20.8.1, build doc step 9.1).
//
// Every copy of a bucket records, in the state document each apply already
// rewrites, which owner's term it follows and how far into it: the term, and
// the origin's sequence of the last entry of that term it applied. Two copies
// with the same pair hold the same entries; of two in one term, the higher
// position holds everything the lower does. The position is the origin's
// sequence, never this node's own log's: on the owner they are the same
// number, on a replica they are unrelated (build doc §1 trap 6), and a replica
// that recorded its own would hold a position no other copy shares.
//
// Dispatch 9 records the lineage; nothing reads it to decide anything until
// the hand-off of dispatch 10.

type lineageCtxKey struct{}

// appliedLineage is what the write path knows of the entry being applied that
// the copy's lineage records: the origin's sequence for it and whether this
// node is that origin.
type appliedLineage struct {
	originSeq  uint64
	originated bool
}

// lineageFrom returns what withLineage attached; the zero value for an apply
// that records no lineage (a standalone node, an entry logged before origins).
func lineageFrom(ctx context.Context) appliedLineage {
	applied, _ := ctx.Value(lineageCtxKey{}).(appliedLineage)
	return applied
}

// mintIncarnation draws a bucket incarnation: random, never 0. It is drawn
// below 2^63 because BSON carries an integer as a signed 64-bit one, which is
// how the stamp and the state document both store it.
func mintIncarnation() (uint64, error) {
	var drawn [8]byte
	for {
		if _, err := rand.Read(drawn[:]); err != nil {
			return 0, fmt.Errorf("drawing a bucket incarnation: %w", err)
		}
		if incarnation := binary.BigEndian.Uint64(drawn[:]) & math.MaxInt64; incarnation != 0 {
			return incarnation, nil
		}
	}
}

// createLineage is the lineage a create's state document starts with: the
// term and incarnation the owner stamped and the create's own position, opened
// on the node that originated it. A create a client sent straight to a node
// that logs nothing for it carries no trusted term, and its incarnation is
// minted here, because no other node will stamp it and the node keeps no log
// to replay it from (review B-2). That is a standalone node, and also a
// one-member cluster, whose client frames take the standalone door while the
// cluster will grow (BUG-0624): there the first term is the membership epoch
// and the copy is opened, as on the owner that stamped it. A create that
// arrived stamped (a coordinator's, a replica's, a replay's) never mints
// here: a number drawn here would differ on every node (trap 10).
func (s *Server) createLineage(ctx context.Context, req CreateBucketRequest) (store.BucketState, error) {
	applied := lineageFrom(ctx)
	state := store.BucketState{Through: applied.originSeq, Opened: applied.originated}
	if generationsTrusted(ctx) {
		state.Term, state.Incarnation = req.Term, req.Incarnation
		return state, nil
	}
	incarnation, err := mintIncarnation()
	if err != nil {
		return store.BucketState{}, err
	}
	state.Incarnation = incarnation
	return state, nil
}

// The in-memory copy of a bucket's term and opened flag, kept beside its id so
// that the write and receive paths need not read the store (spec §20.8.1: 16
// bytes per attached bucket). It is read from the state document the first
// time it is wanted after the bucket is attached, rather than at the attach:
// a start would otherwise read a million state documents to load a million
// buckets. Every writer of either field sets it under the bucket's mutex.
const (
	lineageKnown uint32 = 1 << iota
	lineageOpened
	// lineagePositionZero says the copy's position (through) is zero. The
	// cache keeps 16 bytes per bucket and has no field for the position, and a
	// copy in term 0 is judged opened by copyIsOpened's pre-lineage rule only
	// when its position is zero.
	lineagePositionZero
)
