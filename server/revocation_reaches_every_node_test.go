package server

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// served reports whether the connection still answers a request: a closed
// connection, or a refusal, is not service. It asks the health check, which every
// authenticated session may send and a ring node still answers; the earlier
// engine's list opcode is refused on a ring node (BUG-0950).
func (c *tcpServerClient) served() bool {
	c.t.Helper()
	payload, err := bson.Marshal(&HealthRequest{})
	if err != nil {
		c.t.Fatalf("marshal: %v", err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(transport.NewFrame(transport.OpHealthCheck, payload).Encode()); err != nil {
		return false
	}
	frame, err := transport.DecodeFrame(c.br)
	if err != nil {
		return false
	}
	return frame.Opcode != transport.OpError
}

// TestIdleSessionOnAnotherNodeIsClosedWhenTheUserIsDropped: a member closes a
// dropped user's connections as it applies the change, so an idle connection
// is closed without waiting for the client to send anything.
func TestIdleSessionOnAnotherNodeIsClosedWhenTheUserIsDropped(t *testing.T) {
	cluster := newTestCluster(t, 2, 2)
	defer cluster.stop()
	master := clusterMasterIndex(t, cluster)
	other := 1 - master
	const password = "idle-session-password-123"
	cluster.ok(master, transport.OpUserCreate, userCreateFor(t, "idle-user", password, nil))
	addr := cluster.driverAddrs[other]
	waitForLogin(t, addr, "idle-user", password)
	session := dialTCPServer(t, addr)
	session.loginAs("idle-user", password)

	cluster.ok(master, transport.OpUserDrop, &UserDropRequest{RequestID: "drop-idle-user", Username: "idle-user"})

	// Nothing is sent: the read ends only if the node closes the connection.
	_ = session.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err := session.br.ReadByte()
	var netErr net.Error
	if err == nil || (errors.As(err, &netErr) && netErr.Timeout()) {
		t.Fatalf("the dropped user's idle connection on another node was still open 10s after the drop (read: %v)", err)
	}
}
