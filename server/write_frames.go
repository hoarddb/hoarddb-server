package server

import (
	"context"
	"errors"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// routeWrite sends one write down the path a client's takes, fencedDispatch,
// and returns the answer frame.
func (s *Server) routeWrite(ctx context.Context, op transport.Opcode, payload []byte) (*transport.Frame, error) {
	frame := &transport.Frame{Opcode: op, Payload: payload}
	// The write is held to this node's limits (server/document_limit.go),
	// which a caller of routeWrite does not pass NewHandler to meet. A deferred
	// mark is deliberately not carried (BUG-0582).
	if _, err := s.refuseOversizedWrite(frame); err != nil {
		return errorFrame(frame, err), nil
	}
	return s.fencedDispatch(ctx, frame)
}

// frameError turns an OpError response frame into a Go error, or nil for
// anything else. server/errors.go's own doc comment establishes the
// convention this decodes: an ordinary write refusal comes back as an error
// *frame* with a nil Go error (so the connection survives), which means
// a caller of routeWrite cannot tell success from refusal by looking at the
// Go error alone — it has to inspect the frame the same way a real
// driver's response decoder would.
func frameError(frame *transport.Frame) error {
	if frame == nil || frame.Opcode != transport.OpError {
		return nil
	}
	var errResp ErrorResponse
	if len(frame.Payload) > 0 {
		if err := bson.Unmarshal(frame.Payload, &errResp); err == nil && errResp.Message != "" {
			return &frameRefusal{code: transport.ErrorCode(errResp.Code), message: errResp.Message}
		}
	}
	return errors.New("write refused")
}

// frameRefusal is the error frameError makes of a refusal frame: the frame's
// message, and the wire code it was answered with. codeFor reads the code back,
// because a caller that wraps the error would otherwise turn a retryable UNAVAILABLE into INTERNAL, the
// class that tells a driver to report a bug (BUG-0665).
type frameRefusal struct {
	code    transport.ErrorCode
	message string
}

func (e *frameRefusal) Error() string { return e.message }
