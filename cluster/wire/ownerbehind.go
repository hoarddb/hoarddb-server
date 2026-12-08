package wire

import "time"

// ownerBehindWait bounds how long an owner waits for its own published schema_version to reach
// the one a forwarding member admitted a write under (BUG-1025). A member applies a committed
// bump a few milliseconds after the commit, so a forwarder that applied it first is ahead of
// this owner for about that long; a variable so a test can shorten it.
var ownerBehindWait = time.Second

// ownerBehindPoll is how often the owner looks at its published version while it waits.
const ownerBehindPoll = 2 * time.Millisecond
