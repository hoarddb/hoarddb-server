package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

func TestParseUserManagementCommands(t *testing.T) {
	cases := []struct {
		line   string
		typ    string
		method string
		name   string
		option string
		value  string
	}{
		{"create user alice roles [writer@app, reader@logs]", "user", "create_user", "alice", "roles", "[writer@app, reader@logs]"},
		{"create user alice", "user", "create_user", "alice", "", ""},
		{`create user "bob"`, "user", "create_user", "bob", "", ""},
		{"alter user alice disable", "user", "alter_user", "alice", "detail", "disable"},
		{"alter user alice enable", "user", "alter_user", "alice", "detail", "enable"},
		{"alter user alice password", "user", "alter_user", "alice", "detail", "password"},
		{"drop user alice", "user", "drop_user", "alice", "", ""},
		{"grant role db-manager@app to alice", "user", "grant_role", "alice", "role", "db-manager@app"},
		{"revoke role reader@logs from alice", "user", "revoke_role", "alice", "role", "reader@logs"},
		{"user list", "user", "list_users", "", "", ""},
		{"user describe alice", "user", "describe_user", "alice", "", ""},
		{"master", "global", "master", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.line, func(t *testing.T) {
			cmd, err := ParseCommand(tc.line)
			if err != nil {
				t.Fatalf("ParseCommand(%q): %v", tc.line, err)
			}
			if cmd.Type != tc.typ || cmd.Method != tc.method {
				t.Fatalf("got %s/%s, want %s/%s", cmd.Type, cmd.Method, tc.typ, tc.method)
			}
			if cmd.Name != tc.name {
				t.Fatalf("name = %q, want %q", cmd.Name, tc.name)
			}
			if tc.option != "" {
				if got := cmd.Options[tc.option]; got != tc.value {
					t.Fatalf("option %s = %v, want %q", tc.option, got, tc.value)
				}
			}
		})
	}
}

func TestParseCreateUserRefusesCommandLinePassword(t *testing.T) {
	if _, err := ParseCommand(`create user alice with password "secret"`); err == nil {
		t.Fatal("a password on the command line was accepted; it must be refused so it cannot reach ps or shell history")
	}
}

func TestParseRoleSpec(t *testing.T) {
	spec, err := parseRoleSpec("writer@app")
	if err != nil || spec.Role != "writer" || spec.DB != "app" {
		t.Fatalf("writer@app = %+v, %v", spec, err)
	}
	spec, err = parseRoleSpec("read")
	if err != nil || spec.Role != "read" || spec.DB != "*" {
		t.Fatalf("bare read = %+v, %v", spec, err)
	}
	if _, err := parseRoleSpec("reader@"); err == nil {
		t.Fatal("reader@ parsed, want an error")
	}
}

func TestRolesFromCommand(t *testing.T) {
	cmd, err := ParseCommand("create user alice roles [writer@app, reader@logs]")
	if err != nil {
		t.Fatalf("ParseCommand: %v", err)
	}
	roles, err := rolesFromCommand(cmd)
	if err != nil {
		t.Fatalf("rolesFromCommand: %v", err)
	}
	if len(roles) != 2 || roles[0].Role != "writer" || roles[0].DB != "app" || roles[1].Role != "reader" || roles[1].DB != "logs" {
		t.Fatalf("roles = %+v", roles)
	}
}

// TestGrantAccessPointsAtRoleForm keeps the old access verb from pretending
// to work while still telling the operator the supported spelling.
func TestGrantAccessPointsAtRoleForm(t *testing.T) {
	cmd, err := ParseCommand("grant access to app for alice")
	if err != nil {
		t.Fatalf("ParseCommand: %v", err)
	}
	h := &CommandHandler{terminal: &strings.Builder{}}
	if err := h.Handle(cmd); err == nil || !strings.Contains(err.Error(), "grant role") {
		t.Fatalf("grant access error = %v, want a pointer at 'grant role'", err)
	}
}

// TestMissingFields is the rolling-upgrade guard: a server that does not know
// a field cannot name it in Changed, so a missing entry means the change was
// not applied (spec 6.1 item 3).
func TestMissingFields(t *testing.T) {
	if got := missingFields([]string{"credentials"}, []string{"credentials"}); len(got) != 0 {
		t.Fatalf("missingFields = %v, want none", got)
	}
	if got := missingFields(nil, []string{"credentials"}); len(got) != 1 || got[0] != "credentials" {
		t.Fatalf("missingFields on an echo-less response = %v, want [credentials]", got)
	}
	if got := missingFields([]string{"roles"}, []string{"credentials"}); len(got) != 1 || got[0] != "credentials" {
		t.Fatalf("missingFields = %v, want [credentials]", got)
	}
	if got := missingFields([]string{"roles", "enabled"}, []string{"roles", "enabled"}); len(got) != 0 {
		t.Fatalf("missingFields = %v, want none", got)
	}
}

// pipedSession runs script as a piped session against the server of session,
// the way `printf ... | hoarddb` does, and returns what it printed and the
// error Run reported.
func pipedSession(t *testing.T, session *goldenSession, script string, extra ...CLIOption) (string, error) {
	t.Helper()
	var out bytes.Buffer
	options := append([]CLIOption{
		WithAddress(session.addr), WithInsecureTLS(true), WithCredentials("admin", goldenPassword),
		WithTerminal(&out), WithTheme("plain"), WithInput(strings.NewReader(script)),
	}, extra...)
	c := NewCLI(options...)
	if err := c.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(c.Close)
	runErr := c.Run()
	return out.String(), runErr
}

// TestPipedCreateUserWithoutPasswordLinesNamesTheFile checks that a script that ends where the
// password should be fails with a message that names the way out.
func TestPipedCreateUserWithoutPasswordLinesNamesTheFile(t *testing.T) {
	session := newGoldenSession(t)
	_, err := pipedSession(t, session, "create user bob roles [reader@app]\n")
	if err == nil {
		t.Fatal("a missing password in a piped session was accepted")
	}
	if !strings.Contains(err.Error(), "--password-file") {
		t.Errorf("error %q does not name --password-file", err)
	}
	if strings.Contains(err.Error(), "EOF") {
		t.Errorf("error %q is the bare EOF", err)
	}
}

// TestPipedCreateUserWhoseStatementsAreReadAsThePasswordNamesTheFile: a script
// that leaves out its password lines has its next statements read as the
// password. The refusal must say so, name --password-file, and never print the
// consumed lines, which could be a real password.
func TestPipedCreateUserWhoseStatementsAreReadAsThePasswordNamesTheFile(t *testing.T) {
	scripts := map[string]string{
		"two different statements": "create user dave roles [reader@app]\ncreate database leaked-marker-one\nshow databases\n",
		"an empty line":            "create user dave roles [reader@app]\n\n\nshow databases\n",
	}
	for name, script := range scripts {
		t.Run(name, func(t *testing.T) {
			session := newGoldenSession(t)
			_, err := pipedSession(t, session, script)
			if err == nil {
				t.Fatal("a create user with no password lines was accepted")
			}
			for _, want := range []string{"--password-file", "read as the password"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q lacks %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "did not match") || strings.Contains(err.Error(), "leaked-marker-one") {
				t.Errorf("error %q blames a mismatch or echoes a script line", err)
			}
		})
	}
}

// TestPasswordStdinIsRefusedOnATerminal: without a piped session there is no
// stream to read the line from, and a line typed in the clear defeats the flag.
func TestPasswordStdinIsRefusedOnATerminal(t *testing.T) {
	handler := &CommandHandler{passwordStdin: true}
	_, err := handler.resolveNewPassword()
	if err == nil || !strings.Contains(err.Error(), "--password-file") {
		t.Errorf("--password-stdin on a terminal: error %v, want a refusal naming --password-file", err)
	}
}

// passwordOfLength returns a distinctive password of exactly n characters, so
// a test can tell whether an error message echoed it.
func passwordOfLength(t *testing.T, n int) string {
	t.Helper()
	const source = "Qx7-correct-horse-battery-staple-Zq9"
	if n > len(source) {
		t.Fatalf("passwordOfLength(%d): the source has only %d characters", n, len(source))
	}
	return source[:n]
}

// TestPasswordMinimumCountsCharactersNotBytes: the documented minimum is in
// characters, so twelve two-byte characters meet a minimum of 12 and eleven
// do not, although both are more than 12 bytes.
func TestPasswordMinimumCountsCharactersNotBytes(t *testing.T) {
	handler := &CommandHandler{passwordMinLength: 12}
	if err := handler.checkPasswordMinimum("ana", strings.Repeat("é", 12)); err != nil {
		t.Errorf("twelve two-byte characters were refused: %v", err)
	}
	err := handler.checkPasswordMinimum("ana", strings.Repeat("é", 11))
	if err == nil || !strings.Contains(err.Error(), "11 characters") {
		t.Errorf("eleven two-byte characters (22 bytes): error %v, want a refusal counting 11 characters", err)
	}
}

// TestNewPasswordIsRefusedWhenTheServerReportsNoMinimum: a server that does
// not report password_min_length gives the CLI nothing to check against, and
// the CLI never substitutes a constant of its own, so it refuses and names the
// fix.
func TestNewPasswordIsRefusedWhenTheServerReportsNoMinimum(t *testing.T) {
	handler := &CommandHandler{}
	err := handler.checkPasswordMinimum("ana", passwordOfLength(t, 30))
	if err == nil {
		t.Fatal("a new password was accepted with no minimum reported by the server")
	}
	for _, want := range []string{"did not report", "upgrade the server", "nothing was changed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not say %q", err, want)
		}
	}
}

// TestUserAlterReportsUnknownUser is BUG-0622: the server answers USER_GET for
// an unknown user with found false, so alter and describe print the CLI's own
// sentence instead of the wire error under a "reading user" prefix.
func TestUserAlterReportsUnknownUser(t *testing.T) {
	session := newGoldenSession(t)
	want := `user "ghost" not found; run 'user list' to see the users`
	for _, script := range []string{"alter user ghost disable\nexit\n", "user describe ghost\nexit\n"} {
		_, err := pipedSession(t, session, script)
		if err == nil {
			t.Fatalf("%q: no error for an unknown user", script)
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error = %q, want it to contain %q", script, err, want)
		}
		if strings.Contains(err.Error(), "reading user") || strings.Contains(err.Error(), "describing user") {
			t.Errorf("%q: error = %q carries the wire-error prefix, so the found:false branch did not run", script, err)
		}
	}
}

// TestMasterAndUserListPrintTheMastersClientAddress is BUG-0709: the address
// the CLI prints for the master is the one the server gave, and an address that
// has not arrived is said so, never filled in.
func TestMasterAndUserListPrintTheMastersClientAddress(t *testing.T) {
	cases := []struct {
		name       string
		masterAddr string
		masterNote string
		wantMaster string
		wantList   string
	}{
		{
			name: "address known", masterAddr: "192.0.2.4:7433",
			wantMaster: "cluster master for user changes: node-a at 192.0.2.4:7433\n",
			wantList:   "USERS (master: node-a at 192.0.2.4:7433, config version 2)\n",
		},
		{
			name: "address withheld with a reason", masterAddr: "", masterNote: "it accepts clients on loopback only (127.0.0.1:7433); on that node set tcp.listen to 0.0.0.0:7433",
			wantMaster: "cluster master for user changes: node-a (no address to give: it accepts clients on loopback only (127.0.0.1:7433); on that node set tcp.listen to 0.0.0.0:7433)\n",
			wantList:   "USERS (master: node-a (no address to give: it accepts clients on loopback only (127.0.0.1:7433); on that node set tcp.listen to 0.0.0.0:7433), config version 2)\n",
		},
		{
			name: "address not known yet", masterAddr: "",
			wantMaster: "cluster master for user changes: node-a (its client address has not reached this node yet; run 'master' again in a few seconds)\n",
			wantList:   "USERS (master: node-a (its client address has not reached this node yet; run 'master' again in a few seconds), config version 2)\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var terminal bytes.Buffer
			script := bannerScript()
			script[transport.OpUserList] = server.UserListResponse{Master: "node-a", MasterAddr: tc.masterAddr, MasterAddrNote: tc.masterNote, Version: 2}
			_, c := newStubServer(t, script, &terminal)

			terminal.Reset()
			if err := c.handle("master"); err != nil {
				t.Fatalf("master: %v", err)
			}
			if got := terminal.String(); got != tc.wantMaster {
				t.Errorf("master printed %q, want %q", got, tc.wantMaster)
			}

			terminal.Reset()
			if err := c.handle("user list"); err != nil {
				t.Fatalf("user list: %v", err)
			}
			if got := strings.SplitAfter(terminal.String(), "\n")[0]; got != tc.wantList {
				t.Errorf("user list header = %q, want %q", got, tc.wantList)
			}
		})
	}
}
