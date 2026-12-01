package server

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/transport"
)

// unique on a cluster (GAP-14 build doc Step 7): refused on the bucket's owner
// before its WAL append, deterministic after it, classified on replay, never
// replayed out of order, and loud when a replica disagrees with its owner.

// recordedLog is a slog handler that keeps each record's level, message and
// attributes, for tests that read what a node logged.
type recordedLog struct {
	mu      sync.Mutex
	records []recordedEntry
}

type recordedEntry struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

func (r *recordedLog) Enabled(context.Context, slog.Level) bool { return true }

func (r *recordedLog) Handle(_ context.Context, record slog.Record) error {
	entry := recordedEntry{level: record.Level, msg: record.Message, attrs: make(map[string]string)}
	record.Attrs(func(attr slog.Attr) bool {
		entry.attrs[attr.Key] = attr.Value.String()
		return true
	})
	r.mu.Lock()
	r.records = append(r.records, entry)
	r.mu.Unlock()
	return nil
}

func (r *recordedLog) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *recordedLog) WithGroup(string) slog.Handler      { return r }

// matching returns the records at level whose message contains substring.
func (r *recordedLog) matching(level slog.Level, substring string) []recordedEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	var matched []recordedEntry
	for _, entry := range r.records {
		if entry.level == level && strings.Contains(entry.msg, substring) {
			matched = append(matched, entry)
		}
	}
	return matched
}

// recordClusterLogs makes every node started afterwards log into the returned
// recorder, until the test ends.
func recordClusterLogs(t *testing.T) *recordedLog {
	t.Helper()
	recorder := &recordedLog{}
	clusterTestLogger.Store(slog.New(recorder))
	t.Cleanup(func() { clusterTestLogger.Store(nil) })
	return recorder
}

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
