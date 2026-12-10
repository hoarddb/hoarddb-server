package server

import (
	"testing"
	"time"
)

// The polling helpers the engine's power-loss, drop and stream tests share.

// eventually reports whether cond holds within 15 s.
func eventually(cond func() bool) bool {
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

// pollUntil waits up to 15 s for cond, failing the test with what otherwise.
func pollUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	if !eventually(cond) {
		t.Fatalf("timed out waiting until %s", what)
	}
}

// heldMaterialize holds the first materialise that reaches its catalog commit
// until release is called, and lets every other one through.
