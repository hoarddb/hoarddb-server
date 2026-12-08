package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/transport"
)

// unique on a cluster: refused on the bucket's owner
// before its WAL append, deterministic after it, classified on replay, never
// replayed out of order, and loud when a replica disagrees with its owner.

// refusalOf decodes an error frame, failing unless it is one.
func refusalOf(t *testing.T, frame *transport.Frame) ErrorResponse {
	t.Helper()
	if frame.Opcode != transport.OpError {
		t.Fatalf("answered opcode %s (%s), want an error frame", frame.Opcode, string(frame.Payload))
	}
	var answer ErrorResponse
	if err := bson.Unmarshal(frame.Payload, &answer); err != nil {
		t.Fatalf("decoding the error frame: %v", err)
	}
	return answer
}

// counterValue reads a counter from the default registry by name, 0 when it
// is not registered.
func gatheredCounter(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() == name {
			total := 0.0
			for _, metric := range family.GetMetric() {
				total += metric.GetCounter().GetValue()
			}
			return total
		}
	}
	return 0
}
