package cli

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringGrant reads a role the grammar accepted: <role>@<db>, or a bare <role>, which is every database.
func ringGrant(text string) ring.UserGrant {
	role, database, found := strings.Cut(text, "@")
	if !found {
		return ring.UserGrant{Role: role, DB: "*"}
	}
	return ring.UserGrant{Role: role, DB: database}
}

// ringGrants reads the roles list of create user and alter user roles; an empty list is a
// non-nil empty slice, which alter user takes as "remove every grant".
func ringGrants(st Statement) []ring.UserGrant {
	grants := []ring.UserGrant{}
	roles, _ := st.Arg("roles")
	for _, text := range strings.Split(roles.Text, ",") {
		if text = strings.TrimSpace(text); text != "" {
			grants = append(grants, ringGrant(text))
		}
	}
	return grants
}

// The reads that show whether a user change of unknown outcome landed. They replace the driver's
// "pass WithRequestID" advice, which a command line user cannot follow, and the document read-back
// the data writes print, which says nothing about an account. Their quoted statements are parsed by
// TestOneGrammarForEveryQuotedFix.
const (
	userChangeDescribeAdvice = "Run 'user describe <name>' to see whether the change landed before running it again"
	userDropListAdvice       = "Run 'show users' to see whether the change landed before running it again"
)

// userChangeFailure gives a user change whose answer was lost (the driver's unknown-outcome text)
// the advice of a user statement and exit 8, so a script does not resend it blindly. Any other error
// is returned as it is, for ringFailure. Building the error here keeps the data writes' read-back.
func userChangeFailure(err error, verb, name string) error {
	if !ringFrameUnknown(err) {
		return err
	}
	if !ringNameOK(name) {
		name = strconv.Quote(name)
	}
	advice := strings.Replace(userChangeDescribeAdvice, "<name>", name, 1)
	if verb == "drop user" {
		advice = userDropListAdvice
	}
	message := driverAdviceText(driverRequestIDAdvice.ReplaceAllLiteralString(err.Error(), advice))
	return &RingError{Message: message, Exit: ExitUnavailable, Err: err}
}

// errSessionEnded stops a run whose session the server ended because the statement changed the
// account it was logged in as. The success line and the notice are already printed, so it ends the
// run without an error and without exit 8: the change landed (BUG-1007).
var errSessionEnded = errors.New("the session ended")

// ringSelfChangeNotice says that the session ended because it changed its own account, and what to
// do next: the server ends every session of an account whose password changed or which was
// disabled or dropped, this one included, after answering it.
func ringSelfChangeNotice(name, action string) string {
	quoted := strconv.Quote(name)
	switch action {
	case "password":
		return "session ended: this session changed its own password, so the server ends every session of the account. " +
			"To continue, log in again with the new password, then run 'user describe " + quoted + "' to check the change."
	case "disable":
		return "session ended: this session disabled its own account, so the server ends every session of it. " +
			"Log in again after an administrator runs 'alter user " + quoted + " enable'."
	default:
		return "session ended: this session dropped its own account, so the server ends every session of it. " +
			"Ask an administrator to run 'create user " + quoted + "' if it is still needed."
	}
}

// userStatement runs a user or role statement on the session's own connection. Every refusal
// is the server's text and code (ringFailure); the CLI adds only its own checks of the password.
// Each run draws a fresh request id, and nothing here retries: a statement run again reads its
// fences again (ring-user-store.md 4.3, "The CLI does not retry").
func (s *RingSession) userStatement(ctx context.Context, st Statement) (RingOutput, error) {
	var users RingUsers = s.api
	name := ringText(st, "user")
	switch st.Verb {
	case "create user":
		return s.createUser(ctx, users, st, name)
	case "alter user", "alter user roles":
		return s.alterUser(ctx, users, st, name)
	case "drop user":
		if _, err := users.DropUser(ctx, name, nil); err != nil {
			return RingOutput{}, userChangeFailure(err, st.Verb, name)
		}
		out := ringLines(fmt.Sprintf("user %q dropped", name))
		if name == s.user {
			out.Lines = append(out.Lines, ringSelfChangeNotice(name, "drop"))
			return out, errSessionEnded
		}
		return out, nil
	case "grant role":
		grant := ringGrant(ringText(st, "role"))
		result, err := users.GrantRole(ctx, name, grant, nil)
		if err != nil {
			return RingOutput{}, userChangeFailure(err, st.Verb, name)
		}
		return ringLines(fmt.Sprintf("granted %s@%s to %q (revision %d)", grant.Role, grant.DB, name, result.Revision)), nil
	case "revoke role":
		grant := ringGrant(ringText(st, "role"))
		result, err := users.RevokeRole(ctx, name, grant, nil)
		if err != nil {
			return RingOutput{}, userChangeFailure(err, st.Verb, name)
		}
		return ringLines(fmt.Sprintf("revoked %s@%s from %q (revision %d)", grant.Role, grant.DB, name, result.Revision)), nil
	case "user describe":
		described, err := users.DescribeUser(ctx, name)
		if err != nil {
			return RingOutput{}, err
		}
		return ringDescribeUser(described.User), nil
	}
	// show users and user list.
	list, err := users.ShowUsers(ctx)
	if err != nil {
		return RingOutput{}, err
	}
	out := ringLines(fmt.Sprintf("USERS (revision %d)", list.Revision), "---")
	if len(list.Users) == 0 {
		out.Lines = append(out.Lines, "(no users)")
	}
	for _, user := range list.Users {
		status := "enabled"
		if !user.Enabled {
			status = "disabled"
		}
		out.Lines = append(out.Lines, fmt.Sprintf("%s: %s, roles [%s], login_generation %d", user.Name, status, ringRoleList(user.Roles, "(none)"), user.LoginGeneration))
	}
	return out, nil
}

// createUser takes the password first, so a piped run consumes its password lines whatever the
// server answers, then reads the drop fence and creates with it: a user dropped since the read
// makes the server refuse the create rather than bring the account back.
func (s *RingSession) createUser(ctx context.Context, users RingUsers, st Statement, name string) (RingOutput, error) {
	password, err := s.newUserPassword(users, name)
	if err != nil {
		return RingOutput{}, err
	}
	list, err := users.ShowUsers(ctx)
	if err != nil {
		return RingOutput{}, err
	}
	result, err := users.CreateUser(ctx, name, password, ringGrants(st), list.DropSeq)
	if err != nil {
		return RingOutput{}, userChangeFailure(err, st.Verb, name)
	}
	return ringLines(fmt.Sprintf("user %q created (revision %d)", name, result.Revision)), nil
}

// alterUser reads the account first: an absent name is refused before a password is asked, and
// the change carries the revision read, so a change made in between is refused, not overwritten.
func (s *RingSession) alterUser(ctx context.Context, users RingUsers, st Statement, name string) (RingOutput, error) {
	described, err := users.DescribeUser(ctx, name)
	if err != nil {
		return RingOutput{}, err
	}
	change := ring.UserChange{ExpectSeq: &described.User.Revision}
	action := ringText(st, "action")
	switch {
	case st.Verb == "alter user roles":
		grants := ringGrants(st)
		change.Roles = &grants
	case action == "password":
		password, err := s.newUserPassword(users, name)
		if err != nil {
			return RingOutput{}, err
		}
		change.Password = &password
	default:
		enabled := action == "enable"
		change.Enabled = &enabled
	}
	result, err := users.AlterUser(ctx, name, change)
	if err != nil {
		return RingOutput{}, userChangeFailure(err, st.Verb, name)
	}
	out := ringLines(fmt.Sprintf("user %q altered (revision %d)", name, result.Revision))
	if name == s.user && (action == "password" || action == "disable") {
		out.Lines = append(out.Lines, ringSelfChangeNotice(name, action))
		return out, errSessionEnded
	}
	return out, nil
}

// ringRoleList renders grants as role@db, sorted, or empty when there are none.
func ringRoleList(grants []ring.UserGrant, empty string) string {
	roles := make([]string, 0, len(grants))
	for _, grant := range grants {
		roles = append(roles, grant.Role+"@"+grant.DB)
	}
	sort.Strings(roles)
	if len(roles) == 0 {
		return empty
	}
	return strings.Join(roles, ", ")
}

// ringDescribeUser renders one account as v1.0 did, never with credential material.
func ringDescribeUser(user ring.UserInfo) RingOutput {
	status := "enabled"
	if !user.Enabled {
		status = "disabled"
	}
	const stamp = "2006-01-02T15:04:05Z07:00"
	return ringLines(
		"user:  "+user.Name,
		"status: "+status,
		"roles:  ["+ringRoleList(user.Roles, "")+"]",
		fmt.Sprintf("login_generation: %d", user.LoginGeneration),
		"created: "+user.Created.Format(stamp),
		"password changed: "+user.PasswordChanged.Format(stamp))
}
