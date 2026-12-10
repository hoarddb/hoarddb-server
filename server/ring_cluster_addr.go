package server

import (
	"fmt"
	"net"
	"strings"

	"github.com/hoarddb/hoarddb-server/ring"
)

// normalizeAddr turns a wildcard listen address into one that is actually
// dialable, so that a node advertised as 0.0.0.0:4433 does not make peers try
// to dial 0.0.0.0.
func normalizeAddr(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// parseMember accepts "host:port" (identity is the address) or the explicit
// "id@host:port" form for clusters that want stable node IDs independent of
// address.
func parseMember(spec string) (ring.Node, error) {
	// strings.Cut returns (before, after, found): with no "@" the whole spec is
	// the address, which is the common "identity is the address" form.
	before, after, hasID := strings.Cut(spec, "@")

	id := strings.TrimSpace(before)
	addr := id
	if hasID {
		addr = strings.TrimSpace(after)
		if id == "" {
			return ring.Node{}, fmt.Errorf("cluster: member %q has an empty node id", spec)
		}
	}
	if addr == "" {
		return ring.Node{}, fmt.Errorf("cluster: member %q has an empty address", spec)
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return ring.Node{}, fmt.Errorf("cluster: member %q is not host:port: %w", spec, err)
	}
	return ring.Node{ID: id, Addr: addr}, nil
}
