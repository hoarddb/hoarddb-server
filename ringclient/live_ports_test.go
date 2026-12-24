package ringclient_test

import (
	"fmt"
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

// TestTheLiveServersTwoAddressesNeverShareAPort: the peer address and the driver address are picked
// one after the other, and a kernel that gives the released peer port out again made them the same
// address. The server then refuses to start ("cluster.listen is 127.0.0.1:39559, the port tcp.listen
// already binds"), which failed TestPushHeapInABatch in the release run of 2026-12-23.
func TestTheLiveServersTwoAddressesNeverShareAPort(t *testing.T) {
	kernel := &reusingKernel{bound: map[int]bool{}}
	previous := liveListen
	liveListen = kernel.listen
	defer func() { liveListen = previous }()

	peerAddr, driverAddr := reserveLiveAddrPair(t)
	if peerAddr == driverAddr {
		t.Fatalf("the peer address and the driver address are both %s: the second was picked after the first was released", peerAddr)
	}
	if len(kernel.bound) != 0 {
		t.Fatalf("the reservation left ports bound: %s", fmt.Sprint(kernel.bound))
	}
}
