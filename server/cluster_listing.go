package server

import (
	"strings"
)

// A node holds the catalog entries of the buckets it holds a copy of, not of
// every bucket in the cluster, so a listing answered from its own catalog was
// the node's part of the answer (BUG-0468). The node a client reached asks
// every member for its part, in parallel, and merges them by name: one round
// trip per member, nothing kept per bucket, and nothing a membership change has
// to update. A member that does not answer refuses the listing: a short list
// would read as a correct one.

// memberListDatabasesRequest is the LIST_DATABASES payload one member sends
// another for its part of a cluster-wide listing. It travels on the cluster
// peer port only and is
// not the client's ListDatabasesRequest, whose fields the driver vectors pin;
// a client that sends owned_counts anyway gets this node's owned counts, which
// tell it nothing it could not compute from the ring.
type memberListDatabasesRequest struct {
	// OwnedCounts asks the member to count, per database, only the buckets it
	// is the ring owner of, so the asker can sum the members' counts without
	// naming every bucket. A node outside a cluster ignores it.
	OwnedCounts bool `bson:"owned_counts,omitempty"`
}

// The two fixed phrases around the member's name in a listing refusal.
// ListingRefusalMember reads the name back out by them, so the refusal and the
// reader cannot drift apart.
const (
	listingRefusalBeforeMember = "asks every member of the cluster, and member "
	listingRefusalAfterMember  = " did not answer ("
)

// ListingRefusalMember returns the member a cluster-wide listing refusal
// names, and false when message is not such a refusal. The CLI's `use` reads
// it: a listing the cluster refuses for one silent member must not stop a
// session selecting a database (BUG-0687).
func ListingRefusalMember(message string) (string, bool) {
	_, afterPhrase, found := strings.Cut(message, listingRefusalBeforeMember)
	if !found {
		return "", false
	}
	member, _, found := strings.Cut(afterPhrase, listingRefusalAfterMember)
	return member, found && member != ""
}
