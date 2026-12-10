package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ListensOnLoopbackOnly reports whether a listen address binds loopback and
// so cannot be reached from another machine. A wildcard, an empty host or a
// name other than "localhost" is not loopback: a name may resolve to any
// interface, so only the literal loopback forms are trusted.
func ListensOnLoopbackOnly(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	parsed := net.ParseIP(host)
	return parsed != nil && parsed.IsLoopback()
}

// ListensOnWildcard reports whether a listen address binds every interface.
// The ring advertises such a node as 127.0.0.1 on the same port, which never
// equals the address its seed entry lists.
func ListensOnWildcard(address string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil {
		return false
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		return true
	}
	return false
}

// firstRemoteSeed returns the first configured seed whose host is not
// loopback, or "" when every seed is on this machine. A seed is "host:port" or
// "id@host:port".
func firstRemoteSeed(seedNodes []string) string {
	for _, spec := range seedNodes {
		address := seedAddress(spec)
		if address != "" && !ListensOnLoopbackOnly(address) {
			return address
		}
	}
	return ""
}

// validateClusterReachability refuses a node that would tell peers on other
// machines to dial it on loopback. selfNode advertises Server.Listen as the
// node's ring address, and the internode port is derived from it, so a node
// left on the loopback default while its seeds are elsewhere cannot be reached
// by the peers it joins: every symptom is a timeout and none names the cause.
// A cluster whose seeds are all loopback is a cluster on one machine and is
// left alone.
func (c *Config) validateClusterReachability() error {
	remoteSeed := firstRemoteSeed(c.HashRing.SeedNodes)
	if remoteSeed == "" {
		return nil
	}
	if ListensOnLoopbackOnly(c.Server.Listen) {
		origin := "loopback only"
		if c.Server.Listen == DefaultConfig().Server.Listen {
			origin = "loopback only, the default"
		}
		return fmt.Errorf(`this node listens on %s (%s) but its seed %s is on another machine
       peers would be told to reach this node at %s, which only this machine can do
       set HOARDDB_LISTEN to this machine's real address, the one the other nodes dial, for example
         HOARDDB_LISTEN=192.0.2.1:4433
       and list that same address in HOARDDB_SEED_NODES on every node
       (listening on every interface (0.0.0.0) also works, but only together with HOARDDB_NODE_ID and
       id@address seeds such as node1@192.0.2.1:4433, or the node advertises 127.0.0.1 to its peers)
       to accept drivers from other machines as well, set HOARDDB_TCP_LISTEN=0.0.0.0:7433`,
			c.Server.Listen, origin, remoteSeed, c.Server.Listen)
	}
	if c.TCP.InternodeListen != "" && ListensOnLoopbackOnly(c.TCP.InternodeListen) {
		return fmt.Errorf(`the internode listener is %s (loopback only) but the seed %s is on another machine
       peers dial the internode port, so no other machine can reach this node
       set HOARDDB_TCP_INTERNODE_LISTEN to an address other nodes can reach (for example 0.0.0.0:4434), or unset it to derive it from HOARDDB_LISTEN`,
			c.TCP.InternodeListen, remoteSeed)
	}
	return nil
}

// MembershipFileName is the node's saved member set in its data directory.
// server/membership.go owns its format; config only names it for the earlier
// replicated mode's files, which the ring does not read.
const MembershipFileName = "membership.json"

// seedAddress returns the address part of a "host:port" or "id@host:port" seed.
func seedAddress(spec string) string {
	spec = strings.TrimSpace(spec)
	if _, address, hasID := strings.Cut(spec, "@"); hasID {
		return strings.TrimSpace(address)
	}
	return spec
}

// validateAdvertise checks tcp.advertise, the address a cluster member publishes for drivers. The
// cluster applies a stricter rule when it commits the address (the same host as server.listen);
// this catches a malformed value at start-up, with the fix. The host is checked when the node
// starts in a cluster, against its cluster address.
func validateAdvertise(advertise string) error {
	if advertise == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(advertise)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || portErr != nil || number == 0 || strings.ContainsAny(advertise, "@/% \t\r\n\x00") {
		return fmt.Errorf(`tcp.advertise (HOARDDB_TCP_ADVERTISE) is %q, but it must be host:port with a port from 1 to 65535
       write the address drivers use to reach this node, for example db1.example:7433, with no scheme, user name or spaces
       or remove it to publish tcp.listen`, advertise)
	}
	return nil
}

// ReachableBinds lists the listeners of this node that another machine can reach, each as
// "key=address", in the order peers, drivers, internode, metrics. An empty list means the node
// accepts connections from this machine only. The internode address, when unset, is derived from
// server.listen and so is as reachable as it is; the metrics listener counts only when enabled.
func (c *Config) ReachableBinds() []string {
	peer, peerKey := c.Cluster.Listen, "cluster.listen"
	if peer == "" {
		peer, peerKey = c.Server.Listen, "server.listen"
	}
	var reachable []string
	for _, bind := range []struct {
		key, address string
		active       bool
	}{
		{peerKey, peer, true},
		{"tcp.listen", c.TCP.Listen, true},
		{"tcp.internode_listen", c.TCP.InternodeListen, c.TCP.InternodeListen != ""},
		{"metrics.listen", c.Metrics.Listen, c.Metrics.Enabled},
	} {
		if bind.active && !ListensOnLoopbackOnly(bind.address) {
			reachable = append(reachable, bind.key+"="+bind.address)
		}
	}
	return reachable
}
