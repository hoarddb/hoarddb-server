package server

import (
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
