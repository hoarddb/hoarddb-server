package server

import (
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestTheServerCarriesTheConfiguredStopDrain: replication.stop_drain_ms reaches the cluster node, and a
// node that sets nothing opens with the default 8 s, so an operator who tunes a rolling restart gets
// what was set. [BREAK: drop the StopDrain line of ringPeerPlan.clusterOptions]
func TestTheServerCarriesTheConfiguredStopDrain(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(cfg *config.Config)
		want time.Duration
	}{
		"the default":       {edit: func(*config.Config) {}, want: 8 * time.Second},
		"a configured wait": {edit: func(cfg *config.Config) { cfg.Replication.StopDrainMS = 2500 }, want: 2500 * time.Millisecond},
		"no wait":           {edit: func(cfg *config.Config) { cfg.Replication.StopDrainMS = 0 }, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			peer := ringClusterPeerPort(t)
			cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
				cfg.Server.Listen = peer.addr
				tc.edit(cfg)
			})
			plan, err := planRingPeers(cfg, fingerprint, identity)
			if err != nil {
				t.Fatal(err)
			}
			options, listener, err := plan.clusterOptions(cfg, peer.listener, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			if options.StopDrain != tc.want {
				t.Errorf("the cluster opens with a stop drain of %s, want %s", options.StopDrain, tc.want)
			}
		})
	}
}

// TestServiceStopDrainsTheNodeItStops: a service that stops runs the node's drain, and its result says
// the drain ran and found nothing owed on a member with no copies.
func TestServiceStopDrainsTheNodeItStops(t *testing.T) {
	tr := oneNode(t, nil)
	node := tr.qs("node-a").ringNode
	tr.stop("node-a")
	if result := node.StopDrainResult(); result.Returned.IsZero() || !result.Drained {
		t.Errorf("after the service stopped, the node's drain result is %+v, want a drain that ran and found nothing owed", result)
	}
}

// TestStopDrainsBeforeAnyListenerCloses: the drain runs before Stop closes the driver listener, so a
// driver that writes meanwhile is answered STOPPING on a live connection, and the internode listener
// stays up so the copies can still be reached. [BREAK: move BeginStop below the listener closes in
// Service.Stop]
func TestStopDrainsBeforeAnyListenerCloses(t *testing.T) {
	tr := oneNode(t, nil)
	qs := tr.qs("node-a")
	node := qs.ringNode
	var seen struct {
		ran        bool
		drained    bool
		driverUp   bool
		internode  bool
		hasInternd bool
	}
	qs.afterDrain = func() {
		seen.ran = true
		seen.drained = !node.StopDrainResult().Returned.IsZero()
		seen.driverUp = dialsOK(qs.tcpListener.Addr().String())
		if qs.internodeTCPLn != nil {
			seen.hasInternd = true
			seen.internode = dialsOK(qs.internodeTCPLn.Addr().String())
		}
	}
	tr.stop("node-a")
	switch {
	case !seen.ran:
		t.Fatal("Service.Stop never reached the point after the drain")
	case !seen.drained:
		t.Error("the node had not drained when Stop reached its first listener close")
	case !seen.driverUp:
		t.Error("the driver listener was already closed when the drain finished")
	case seen.hasInternd && !seen.internode:
		t.Error("the internode listener was already closed when the drain finished")
	}
}

func dialsOK(address string) bool {
	connection, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return false
	}
	_ = connection.Close()
	return true
}
