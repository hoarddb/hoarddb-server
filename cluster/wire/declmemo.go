package wire

import (
	"sync"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
)

// declMemo is what one pass of the boot replay remembers of the declarations it read once. A replay
// applies the records of a bucket one after another, and every cold apply would otherwise read the
// declaration again from a node that may be busy replaying too. The pass owns the memo
// (replayDeferrals) and drops it when it ends; a recoverPair replay has none. It holds successes only:
// a failed read is read again by the next record.
type declMemo struct {
	mu    sync.Mutex
	views map[memoKey]SchemaView
}

type memoKey struct{ db, bucketID uint64 }

// replayMemo is the memo as the apply of one record of the replay of pair slot sees it.
type replayMemo struct {
	memo *declMemo
	// slot is the pair being replayed: a declaration that lives there is changed by the replay itself, so
	// it is never memoised and every record of that pair reads it again.
	slot uint16
	// declVersion is the declaration version the record was written under; a memoised declaration in
	// force at an older version is read again.
	declVersion int64
}

// get returns the declaration read earlier in this pass, if it is in force at record's declaration version or later.
func (r *replayMemo) get(db, bucketID uint64) (SchemaView, bool) {
	r.memo.mu.Lock()
	defer r.memo.mu.Unlock()
	remembered, ok := r.memo.views[memoKey{db, bucketID}]
	if !ok {
		return SchemaView{}, false
	}
	if _, version := machine.EffectiveTable(remembered.Decl, remembered.Published); version < r.declVersion {
		return SchemaView{}, false
	}
	return remembered, true
}

// put remembers a declaration read in this pass, unless it lives in the pair being replayed.
func (r *replayMemo) put(fetcher *Fetcher, db, bucketID uint64, view SchemaView) {
	encID, err := store.EncodeComponent(view.Name)
	if err != nil {
		return
	}
	read, err := fetcher.placement(db, encID)
	if err != nil || read.Slot == r.slot {
		return
	}
	r.memo.mu.Lock()
	defer r.memo.mu.Unlock()
	if r.memo.views == nil {
		r.memo.views = map[memoKey]SchemaView{}
	}
	r.memo.views[memoKey{db, bucketID}] = view
}
