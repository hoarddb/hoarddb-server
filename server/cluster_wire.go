package server

import (
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// nodeResponse frames a node-to-node response payload.
func nodeResponse(op transport.Opcode, req *transport.Frame, payload any, err error) (*transport.Frame, error) {
	body, merr := bson.Marshal(payload)
	if merr != nil {
		return transport.NewFrameWithID(transport.OpError, req.RequestID, nil), fmt.Errorf("marshal %s response: %w", op, merr)
	}
	return transport.NewFrameWithID(op, req.RequestID, body), err
}
