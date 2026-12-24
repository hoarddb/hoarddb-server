package main

import (
	"github.com/hoarddb/hoarddb-server/internal/dialtrust"
	"github.com/hoarddb/hoarddb-server/transport"
)

// trustFor pins the server's key when a fingerprint is given and otherwise
// skips certificate checks for this machine only.
func trustFor(addr, fingerprint string) (transport.TrustPolicy, error) {
	if err := dialtrust.Check("-addr", "-fingerprint", addr, fingerprint); err != nil {
		return transport.TrustPolicy{}, err
	}
	if pins := dialtrust.Pins(fingerprint); len(pins) > 0 {
		return transport.TrustPolicy{Expected: pins}, nil
	}
	return transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "edgewrite benchmark tool, loopback address"}}, nil
}
