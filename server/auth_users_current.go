package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// A cluster member confirms its user table is current before it answers a client-first. A client's
// first login holds no keys yet: a member
// that has not applied a recent user create or password change would challenge with the old salt,
// the client would derive the wrong keys and wipe the password, and the proof would be refused as
// CREDENTIALS. So the member takes the leader's read index (wire.Node.UsersReadIndex, one internal
// round trip) and waits until its follower has installed that state_seq, both inside
// loginCatchUpBound. A one-voter node has no other table to be behind and asks nothing.
//
// Rule 11: one round trip and one watermark wait per login, none per request, nothing per bucket.

// loginCatchUpBound bounds the read index and the wait for the install of one login: below the
// shortest login deadline of a client (hoarddb-go's dial of a ring member, 5 s, which also covers
// the connection and TLS), so the client reads this server's refusal and not its own timeout.
const loginCatchUpBound = 3 * time.Second

// loginReadIndexHook, when set, is called each time a login asks for the read index. Tests count it.
var loginReadIndexHook func()

// usersCurrentGate is a cluster member's way to the current table: the leader's read index and its
// own follower's watermark.
type usersCurrentGate struct {
	readIndex func(ctx context.Context) (int64, error)
	installed installWaiter
}

// errUsersBehind refuses a login whose read index this member did not install within the bound.
var errUsersBehind = errors.New("this node has not installed the cluster's latest user changes yet")

// awaitUsersCurrent returns once this node's user table holds every user change the cluster
// acknowledged before the call, or the refusal of the login: a NO_QUORUM *cluster.Error when no
// majority confirmed the read index, errUsersBehind when the install did not follow in time.
func (s *Server) awaitUsersCurrent(ctx context.Context) error {
	gate := s.loginUsersCurrent.Load()
	if gate == nil {
		return nil
	}
	if loginReadIndexHook != nil {
		loginReadIndexHook()
	}
	ctx, cancel := context.WithTimeout(ctx, loginCatchUpBound)
	defer cancel()
	seq, err := gate.readIndex(ctx)
	if err != nil {
		return fmt.Errorf("the read index of a login: %w", err)
	}
	if err := gate.installed.awaitInstalled(ctx, seq); err != nil {
		return fmt.Errorf("%w: %w", errUsersBehind, err)
	}
	return nil
}

// usersCurrentRefusal is the text a client reads for a refusal of awaitUsersCurrent: the
// NO_QUORUM text of the read index, or the behind text of the install.
func usersCurrentRefusal(err error) string {
	var coded *cluster.Error
	if errors.As(err, &coded) {
		return coded.Message
	}
	return fmt.Sprintf("this node has not yet applied the cluster's latest user changes, so it cannot check a login against them (it waited %v). "+
		"Retry in a moment, or connect to another member; run 'nodes' to see which members are up", loginCatchUpBound)
}
