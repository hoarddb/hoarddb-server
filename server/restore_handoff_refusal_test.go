package server

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestARestoreWrapKeepsTheClassOfTheRefusalItWraps is BUG-0665 at every site
// restore wraps a refusal frame (the database create, the bucket create, the
// --drop delete, the store declaration): whatever class the routed operation
// answered with is the class the wrapped error is answered with.
func TestARestoreWrapKeepsTheClassOfTheRefusalItWraps(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want transport.ErrorCode
	}{
		{"a hand-off in progress", ErrHandoffInProgress, transport.ErrUnavailable},
		{"a member whose disk is full", ErrMemberDiskFull, transport.ErrUnavailable},
		{"a database being created twice", ErrDatabaseAlreadyExists, transport.ErrAlreadyExists},
		{"a bucket that is not there", ErrBucketNotFound, transport.ErrNotFound},
		{"a request the server cannot name a class for", errors.New("something broke"), transport.ErrInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := errorFrame(&transport.Frame{}, tc.err)
			wrapped := fmt.Errorf("creating bucket %s/%s for restore: %w", testDatabase, testBucket, frameError(refusal))
			if got := codeFor(wrapped); got != tc.want {
				t.Errorf("the refusal %q wrapped by restore is answered with code %d, want %d", tc.err, got, tc.want)
			}
			if !strings.Contains(wrapped.Error(), tc.err.Error()) {
				t.Errorf("the wrapped refusal reads %q, want the refusal's own message %q kept", wrapped, tc.err)
			}
		})
	}
}

// TestRefusalsTheServerRaisesForACallerOrAMemberHaveTheirOwnClass is BUG-0665
// for the sentinels codeFor had no case for: the replication-factor refusals
// and a restore that does not fit the disk.
func TestRefusalsTheServerRaisesForACallerOrAMemberHaveTheirOwnClass(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want transport.ErrorCode
	}{
		{"a factor on a standalone server", errRFStandalone("b", 3), transport.ErrInvalidArgument},
		{"a factor above the member count", errRFAboveMemberCount("b", 5, 3), transport.ErrInvalidArgument},
		{"a member that cannot honour a factor", errRFPeerCannotHonourIt("b", 3, "n2"), transport.ErrUnavailable},
		{"a restore that does not fit the disk", fmt.Errorf("%w: bucket d/b needs roughly 9 free byte(s)", ErrRestoreInsufficientDiskSpace), transport.ErrUnavailable},
	} {
		if got := codeFor(tt.err); got != tt.want {
			t.Errorf("%s answers code %d, want %d: %v", tt.name, got, tt.want, tt.err)
		}
	}
}
