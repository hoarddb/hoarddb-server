package server

import "testing"

// TestCapabilitiesHaveNoAuthToken: a login is the challenge-response exchange and no token exists
// to resume one, so the capability list an AUTH reply carries must not advertise one. The
// advertisement was removed with the token wire fields; this keeps it
// from coming back.
func TestCapabilitiesHaveNoAuthToken(t *testing.T) {
	if containsString(serverCapabilities(), "auth_token") {
		t.Fatalf("serverCapabilities() = %v, which still advertises auth_token", serverCapabilities())
	}
}
