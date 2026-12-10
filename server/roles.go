package server

import (
	"fmt"
	"strings"

	"github.com/hoarddb/hoarddb-server/authrules"
)

// The built-in roles, named by authrules, which the cluster's appliers share: the server keeps
// no role table of its own (ring user store spec 4.2, F10). Their names are the privilege names
// Action.String reports, so an error that says what is missing is also what to grant.
const (
	roleRoot            = authrules.RoleRoot
	roleReader          = authrules.RoleReader
	roleWriter          = authrules.RoleWriter
	roleDBManager       = authrules.RoleDBManager
	roleUserManager     = authrules.RoleUserManager
	roleClusterManager  = authrules.RoleClusterManager
	roleBackupOperator  = authrules.RoleBackupOperator
	roleRestoreOperator = authrules.RoleRestoreOperator
)

// errUnknownRole names the valid roles, and the role's name when the one given
// is a name this release maps to a role (authrules.RenamedRole), because a
// mistyped role stored as it is would silently grant nothing.
func errUnknownRole(role string) error {
	hint := ""
	if current, renamed := authrules.RenamedRole(role); renamed {
		hint = fmt.Sprintf(": the role is called %q", current)
	}
	return fmt.Errorf("%w %q%s. The valid roles are %s", ErrUnknownRole, role, hint, strings.Join(authrules.RoleNames(), ", "))
}

// checkGrants refuses a grant naming an unknown role and returns the grants
// with repeats dropped.
func checkGrants(grants []Grant) ([]Grant, error) {
	for _, grant := range grants {
		if !authrules.KnownRole(grant.Role) {
			return nil, errUnknownRole(grant.Role)
		}
	}
	return dedupeGrants(grants), nil
}

// dedupeGrants drops repeats of an identical grant, keeping the first. A
// second copy would outlive a revoke of the first.
func dedupeGrants(grants []Grant) []Grant {
	seen := make(map[Grant]struct{}, len(grants))
	unique := grants[:0:0]
	for _, grant := range grants {
		if _, dup := seen[grant]; dup {
			continue
		}
		seen[grant] = struct{}{}
		unique = append(unique, grant)
	}
	return unique
}
