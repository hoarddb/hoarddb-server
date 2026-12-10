package processlogin

import "testing"

// TestOneLoginPerAccount: every caller of one account gets the same Login, so the process
// derives its keys once; another account or password is a different Login.
func TestOneLoginPerAccount(t *testing.T) {
	first := For("admin", "pw")
	if second := For("admin", "pw"); second != first {
		t.Error("two calls for one account made two Logins")
	}
	if other := For("admin", "other"); other == first {
		t.Error("a different password shares a Login")
	}
	if other := For("root", "pw"); other == first {
		t.Error("a different user shares a Login")
	}
}
