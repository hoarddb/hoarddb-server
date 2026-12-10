package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/hoarddb/hoarddb-server/clusterpepper"
)

// A cluster member's user store (ring user store spec 5.5, 6.3, 7.3): the rows of the cluster's
// replicated table, installed by the table follower, checked under the cluster's password key.
// Nothing is read from or written to users.json, and no path but the follower writes the
// in-memory store. Rule 11: one atomic pointer per node; nothing per bucket, store or user.

// clusterPasswordKey is where a cluster member's AuthManager takes the cluster's password key:
// the ring node (wire.Node.PasswordKey). It answers an error with the case's rule 3 text when
// this node cannot check a password now (no users yet, the key not fetched, a witness).
type clusterPasswordKey interface {
	PasswordKey() (clusterpepper.Key, string, error)
}

// clusterKeySource holds the key source in an atomic pointer: set once the ring node opens.
type clusterKeySource struct{ source clusterPasswordKey }

// ErrUsersInCluster refuses a user change that would write a cluster member's store directly
// (the legacy user statements, the offline paths): its users are the cluster's table.
var ErrUsersInCluster = errors.New("this node is a cluster member: its users live in the cluster's replicated state and change only through the ring user commands " +
	"(create_user, alter_user, drop_user, grant_role, revoke_role, as ringclient and current drivers send them). " +
	"The hoarddb CLI's user statements do not reach them in this build. Nothing was changed")

// ErrResetPasswordInCluster is the refusal of the offline reset on a cluster member (ring user
// store spec 6.7): its users live in the cluster's replicated state, which a stopped node cannot
// change, and it keeps no users.json.
var ErrResetPasswordInCluster = errors.New("--reset-password does not work on a cluster with more than one voter: users live in the cluster's replicated state, which a stopped node cannot change. " +
	"Start the cluster, log in on any node as another administrator (an account with user-manager or root), and run 'alter user <name> password'. " +
	"If no other administrator can log in, the cluster's users cannot be recovered offline: the reset works only on a cluster whose single voter is the node it runs on. See \"Keep two administrators\" in the user-management page")

// errClusterKeyNotOpen is the refusal of a login before the ring node opened: the node cannot
// know the cluster's key yet.
var errClusterKeyNotOpen = errors.New("password logins are not available on this node yet: it is still starting and has not opened its cluster state. Retry in a moment")

// SetClusterPasswordKey points a cluster member's logins at the ring node's password key.
func (am *AuthManager) SetClusterPasswordKey(source clusterPasswordKey) {
	am.clusterKey.Store(&clusterKeySource{source: source})
}

// passwordKey is the cluster's password key and its kid, or the refusal of a login now.
func (am *AuthManager) passwordKey() (clusterpepper.Key, string, error) {
	held := am.clusterKey.Load()
	if held == nil {
		return clusterpepper.Key{}, "", errClusterKeyNotOpen
	}
	return held.source.PasswordKey()
}

// refuseInCluster is the guard of every path that would write the store directly.
func (am *AuthManager) refuseInCluster(what string) error {
	if am.clusterMember {
		return fmt.Errorf("%s: %w", what, ErrUsersInCluster)
	}
	return nil
}

// clusterOffMarkers are the files only a node started without a cluster wrote: users.json is
// its user list, auth.token.key its password key file. A ring directory without either is a
// cluster directory.
var clusterOffMarkers = []struct{ file, description string }{
	{"users.json", "the old single-node user list"},
	{"auth.token.key", "the old single-node password key file"},
}

// ClusterOffLeftoverKeyFile is the one marker a cluster member can legitimately carry: v1.1 and v1.2
// built the old password key file unconditionally, so a member of those releases has an
// auth.token.key it never used.
const ClusterOffLeftoverKeyFile = "auth.token.key"

// RefuseClusterOffDirectory stops a start whose data directory a node without a cluster wrote
// (cluster-always-on spec section 6, D4). That layout is neither read nor converted: its users
// and its password key are in files this release has no use for, so serving beside them would
// hide accounts the operator thinks exist. The text names the way out, a dump from the release
// that wrote the directory and a restore here. It reads only; nothing is created or changed.
//
// A directory that holds auth.cluster.pepper was a cluster member's, which a node without a
// cluster never writes. Its auth.token.key is a harmless leftover: the function returns it as
// leftover, for the caller to log, and does not refuse. A users.json beside the pepper is still
// refused, because an operator may think its accounts exist, but with the move-it text: the
// directory is a cluster's and a dump and restore would lose its users.
func RefuseClusterOffDirectory(dataDir string) (leftover string, err error) {
	present := map[string]bool{}
	for _, name := range []string{"users.json", ClusterOffLeftoverKeyFile, "auth.cluster.pepper"} {
		_, statErr := os.Stat(filepath.Join(dataDir, name))
		switch {
		case errors.Is(statErr, os.ErrNotExist):
			continue
		case statErr != nil:
			return "", fmt.Errorf("checking %s for the files of a node without a cluster: %w", dataDir, statErr)
		}
		present[name] = true
	}
	if present["auth.cluster.pepper"] {
		if present["users.json"] {
			usersPath := filepath.Join(dataDir, "users.json")
			return "", fmt.Errorf( //nolint:staticcheck // ST1005: the text names the fix and ends in a full stop like the other start-up refusals
				"%s holds a users.json beside auth.cluster.pepper, so this is a cluster member's data directory with an old user list in it. "+
					"This release does not read users.json: its accounts are not in the cluster. "+
					"Move it out of the data directory (for example mv %s ~/users.json.old), keep it if you may need the account names, and start again. "+
					"Nothing was changed.", dataDir, usersPath)
		}
		if present[ClusterOffLeftoverKeyFile] {
			return ClusterOffLeftoverKeyFile, nil
		}
		return "", nil
	}
	var held []string
	for _, marker := range clusterOffMarkers {
		if present[marker.file] {
			held = append(held, marker.file+", "+marker.description)
		}
	}
	if len(held) == 0 {
		return "", nil
	}
	return "", fmt.Errorf( //nolint:staticcheck // ST1005: the text names the fix and ends in a full stop like the other start-up refusals
		"%s was written by a node started without a cluster (it holds %s). "+
			"This release does not read it and does not convert it. "+
			"To keep the data: start the hoardDB release that wrote the directory on %s (this release cannot open a directory written before 1.3), "+
			"run 'hoarddb dump --out backup.hoarddump' with that release's hoarddb "+
			"(add '--member <node id>=<host:port>' if it says the node publishes no client address), stop it, "+
			"start this release on an empty directory, then run 'hoarddb restore backup.hoarddump' and create the users again; "+
			"users are not in a dump. Nothing was changed.",
		dataDir, strings.Join(held, "; "), dataDir)
}
