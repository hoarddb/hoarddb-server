package server

import (
	"net"
	"strings"
)

// Where a client reaches a cluster member (BUG-0709).
//
// A member's ring address is the identity its peers dial for membership; the
// cluster peer port is not the driver port, and nothing on it answers a client. A
// client connects to the member's driver listener (tcp.listen), which is local
// configuration the member set does not carry. Each node therefore says its own
// driver address on its own gossip record (Peer.Driver), and every node keeps
// what its peers said in a table of one short string per member.
//
// Like Peer.Store, the word is a node's own: a receiver never takes one
// node's word about another, and the table is memory only. A restarted node
// relearns every peer's address with its first gossip round, and until then
// says the address is not known rather than printing the ring address.
//
// Cost: one address per cluster member in memory and one
// per gossip message, none per bucket or store, no metric, and a membership
// change touches only the member it adds or removes.

// driverAddress is the address a client can connect to on this node: its
// tcp.listen, with a wildcard host (0.0.0.0, ::, or none) replaced by the host
// of ringAddr. The ring host is what the cluster already dials this node by,
// so it is the one name known to reach it; there is no separate advertise
// setting. A node on a wildcard whose ring address is also loopback (a
// one-machine cluster) is therefore shown on 127.0.0.1. It returns "" when
// tcp.listen is unset or malformed.
func (s *Server) driverAddress(ringAddr string) string {
	host, port, err := net.SplitHostPort(strings.TrimSpace(s.config.TCP.Listen))
	if err != nil || port == "" {
		return ""
	}
	if isWildcardHost(host) {
		host = "127.0.0.1"
		if ringHost, _, err := net.SplitHostPort(ringAddr); err == nil && !isWildcardHost(ringHost) {
			host = ringHost
		}
	}
	return net.JoinHostPort(host, port)
}

func isWildcardHost(host string) bool {
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		return true
	}
	return false
}

// ownDriverAddress is the address clients use to reach this node.
func (s *Server) ownDriverAddress() string {
	return s.driverAddress(normalizeAddr(s.config.Server.Listen))
}
