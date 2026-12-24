package cli

import (
	"context"
	"sync"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// ringWaitingDial reads describe_node through the in-repo wire decoder for the waiting members
// the pinned driver drops. It opens a short-lived connection for one read: only 'status' asks, and
// a status call is rare enough that keeping a second pool open is worse than one dial.
type ringWaitingDial struct {
	opts     ringclient.Options
	user     string
	password string
	// login is made once so the password key is derived once, not on every status call.
	mu    sync.Mutex
	login *ringclient.Login
}

// newRingWaitingDial builds the in-repo describe_node reader for a session's address, account
// and trust settings.
func newRingWaitingDial(addr, user, password, fingerprint string, fingerprints []string, insecure bool) *ringWaitingDial {
	return &ringWaitingDial{
		opts: ringclient.Options{Addr: addr, Fingerprint: fingerprint, Fingerprints: fingerprints, Insecure: insecure,
			DialTimeout: ringDialTimeout, RequestTimeout: ringDialTimeout},
		user: user, password: password,
	}
}

// DescribeNodeWithWaiting reads the node's facts and catch_up state through the in-repo decoder
// in one describe_node request. It reports present false when the server sent no catch_up member.
func (d *ringWaitingDial) DescribeNodeWithWaiting(ctx context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error) {
	if d == nil {
		return ring.NodeDescription{}, cluster.CatchUp{}, false, nil
	}
	d.mu.Lock()
	if d.login == nil {
		d.login = ringclient.NewLogin(d.user, d.password)
	}
	login := d.login
	d.mu.Unlock()
	opts := d.opts
	opts.Login = login
	client, err := ringclient.Dial(ctx, opts)
	if err != nil {
		return ring.NodeDescription{}, cluster.CatchUp{}, false, err
	}
	node, readErr := client.DescribeNode(ctx)
	closeErr := client.Close()
	if readErr != nil {
		return ring.NodeDescription{}, cluster.CatchUp{}, false, readErr
	}
	if closeErr != nil {
		return ring.NodeDescription{}, cluster.CatchUp{}, false, closeErr
	}
	if node.CatchUp == nil {
		return ringNodeDescription(node), cluster.CatchUp{}, false, nil
	}
	return ringNodeDescription(node), *node.CatchUp, true, nil
}

// ringNodeDescription converts the in-repo reader's description into the driver's shape so status
// can print either source through one path.
func ringNodeDescription(node ringclient.NodeDescription) ring.NodeDescription {
	out := ring.NodeDescription{
		NodeID: node.NodeID, Version: node.Version, UptimeMS: node.UptimeMS, MemberState: node.MemberState,
		Members: node.Members, Voters: node.Voters, Epoch: node.Epoch, Leader: node.Leader, DefaultRF: node.DefaultRF,
		Serving: node.Serving, StateRange: node.StateRange, RefusedPeers: node.RefusedPeers, KeyID: node.KeyID,
		ClusterIdentity: node.ClusterIdentity, ClusterVersion: node.ClusterVersion, PasswordKey: node.PasswordKey,
	}
	if node.Host != nil {
		host := &ring.HostDescription{CPUs: node.Host.CPUs, HostCPUs: node.Host.HostCPUs, MemUsed: node.Host.MemUsed,
			MemTotal: node.Host.MemTotal, MemSource: node.Host.MemSource}
		if node.Host.Load != nil {
			host.Load = &ring.Load{One: node.Host.Load.One, Five: node.Host.Load.Five, Fifteen: node.Host.Load.Fifteen}
		}
		if node.Host.Process != nil {
			host.Process = &ring.ProcessMemory{Used: node.Host.Process.Used, Limit: node.Host.Process.Limit}
		}
		out.Host = host
	}
	return out
}
