package wire

import (
	"net"
	"net/netip"
	"strings"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ClientAddrFor returns the client address a node commits for itself (the tcp.advertise and
// tcp.listen keys). An advertise address is the operator's word and is taken as written; the
// cluster still checks it when it commits (cluster.ValidateClientAddr). Without one, the listen
// address is committed when another machine could dial it and the cluster would accept it. A
// loopback listen address ("127.0.0.1:7434", "localhost:7434") is committed only when clusterAddr,
// the address peers dial this node at, is loopback too: such a ring lives on one machine, so its
// drivers do as well. A wildcard, hostless, zoned or malformed listen address ("0.0.0.0:7434",
// ":7434", "[fe80::1%eth0]:7434"), or a loopback one on a ring other machines dial, commits
// nothing. A member that commits nothing has no driver address: drivers send its traffic
// through the node they dialled, and a claim on its documents sent elsewhere is refused.
func ClientAddrFor(advertise, listen, clusterAddr string) string {
	if advertise != "" {
		return advertise
	}
	if _, _, err := net.SplitHostPort(listen); err != nil || cluster.ValidateClientAddr(listen, listen) != nil {
		return ""
	}
	if isLoopbackHostPort(listen) && !isLoopbackHostPort(clusterAddr) {
		return ""
	}
	return listen
}

// isLoopbackHostPort reports whether addr's host is localhost or a loopback IP.
func isLoopbackHostPort(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Unmap().IsLoopback()
}
