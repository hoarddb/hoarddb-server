package server

import (
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

// Every member must run the same memtable, because 15% of it is the largest
// batch a member can apply in one transaction: a replica at a smaller size
// cannot apply an owner's batch whole (cluster-settings-spec.md §9.3). Stage 1
// of the host-scaled memtable (memtable-host-scaled-design.md §3) refuses a
// join that would mix sizes and logs members that already do; asking the
// seeds before the store opens is not built yet.

// A batch too large for the store is the operation's answer only when every
// member has the same bound. A replica at a smaller memtable than the owner
// that committed a batch cannot commit it in one transaction, and taking that
// refusal for the answer would mark the entry applied with none of it written
//. On an entry its owner reports applied, the replica refuses the
// push instead: nothing is marked applied, the owner re-sends it, and the
// stream stalls with this reason until the member is resized. An entry whose
// owner reports no outcome (an older build) or a refusal keeps the refusal as
// its answer, as before.

// largeCommitBytes is the batch size above which the owner records that it
// committed an entry (store.BucketState.LargeCommits), so a re-send rebuilt
// from its log still says so: half the bound of the smallest memtable a member
// may run. The store counts keys and values only; the half absorbs the
// per-entry overhead Badger adds to its own estimate.
var largeCommitBytes = config.MemtableBatchBytes(config.MinMemtableMB) / 2

// largeCommitEntries is the same record's threshold in keys: the
// store bounds a batch by its entries as well as its bytes, and a batch of
// many small documents reaches the entry bound of the smallest memtable
// (52,428 at 32 MiB) while far under largeCommitBytes. It is a quarter of that
// bound, not a half, because the owner's own replay writes one key per
// document where a replica's live apply writes two (the read-repair version):
// an entry the owner first commits at replay counts half the keys the replica
// will, and the second half absorbs keys that differ between two copies, such
// as index entries an overwrite removes.
var largeCommitEntries = storage.BatchEntryBound(config.MemtableBatchBytes(config.MinMemtableMB)) / 4
