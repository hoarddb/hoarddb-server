package server

import (
	"testing"
)

// TestBucketRFCapabilityIsAdvertisedAtAuth pins the client-facing half of the
// same exchange. A driver that wants to set a factor asserts the capability and
// learns at AUTH whether this server honours it, rather than sending a field
// that is silently dropped. Ported from e89e479 as is.
func TestBucketRFCapabilityIsAdvertisedAtAuth(t *testing.T) {
	if !containsString(serverCapabilities(), featureBucketRF) {
		t.Errorf("the server's AUTH capabilities do not advertise %q: %v", featureBucketRF, serverCapabilities())
	}
}
