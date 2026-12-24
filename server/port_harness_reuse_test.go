package server

import (
	"net"
	"testing"
)

// reusingKernel plays a kernel that hands out the lowest free port, so a port released a moment
// ago is the next one given. Linux does this now and then on a busy host.
type reusingKernel struct{ bound map[int]bool }

func (k *reusingKernel) listen() (net.Listener, error) {
	for port := 40000; ; port++ {
		if !k.bound[port] {
			k.bound[port] = true
			return &reusedListener{kernel: k, port: port}, nil
		}
	}
}

type reusedListener struct {
	net.Listener
	kernel *reusingKernel
	port   int
}

func (l *reusedListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: l.port}
}

func (l *reusedListener) Close() error {
	delete(l.kernel.bound, l.port)
	return nil
}

// TestANodesRingAndDriverAddressesNeverShareAPort: the ring address was picked and released before
// the driver port was bound, so a kernel that gives the released port out again made them the same
// address, and the node refuses to start with cluster.listen on the port tcp.listen binds
// (TestBlobDirHoldsPayloads, and the same refusal in ringclient in the release run of 2026-12-23).
func TestANodesRingAndDriverAddressesNeverShareAPort(t *testing.T) {
	kernel := &reusingKernel{bound: map[int]bool{}}
	previous := loopbackListen
	loopbackListen = kernel.listen
	defer func() { loopbackListen = previous }()

	ports := reserveNodePorts(t)
	if ports.ringAddr == ports.driverAddr {
		t.Fatalf("the ring address and the driver address are both %s: the driver port was bound after the ring port was released", ports.ringAddr)
	}
}
