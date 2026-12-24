package wire

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"
)

// pinLogRecord is one slog record captured with its attributes flattened to strings.
type pinLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

type pinLogCapture struct {
	mu      sync.Mutex
	records []pinLogRecord
}

type pinLogHandler struct{ capture *pinLogCapture }

func (h pinLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h pinLogHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := map[string]string{}
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = fmt.Sprint(attr.Value.Any())
		return true
	})
	h.capture.mu.Lock()
	h.capture.records = append(h.capture.records, pinLogRecord{level: record.Level, msg: record.Message, attrs: attrs})
	h.capture.mu.Unlock()
	return nil
}

func (h pinLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h pinLogHandler) WithGroup(string) slog.Handler      { return h }

func (c *pinLogCapture) with(level slog.Level, msg string) []pinLogRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []pinLogRecord
	for _, record := range c.records {
		if record.level == level && record.msg == msg {
			found = append(found, record)
		}
	}
	return found
}

// TestDumpPinLogsOpenEndAndHalfAgeWarning: the info lines for an opened and an ended pin and
// the once-per-pin warn at half the maximum age.
func TestDumpPinLogsOpenEndAndHalfAgeWarning(t *testing.T) {
	capture := &pinLogCapture{}
	previous := slog.Default()
	slog.SetDefault(slog.New(pinLogHandler{capture: capture}))
	t.Cleanup(func() { slog.SetDefault(previous) })
	fx := newDumpFixture(t)
	fx.opts.Idle = time.Hour
	fx.mustOpen(dumpID(1), "ada", dumpDBA)

	opened := capture.with(slog.LevelInfo, "dump snapshot opened")
	if len(opened) != 1 {
		t.Fatalf("opening one pin logged %d 'dump snapshot opened' lines, want 1", len(opened))
	}
	for key, want := range map[string]string{"id": "01010101", "user": "ada", "epoch": "7", "databases": "1"} {
		if got := opened[0].attrs[key]; got != want {
			t.Errorf("dump snapshot opened %s = %q, want %q", key, got, want)
		}
	}

	fx.clock.advance(15 * time.Minute)
	fx.pins.reap()
	const warning = "a dump snapshot has been open for 15 min; every read on this node of a key rewritten since walks the versions it keeps, and the node's memory grows with every write until it ends"
	warnings := capture.with(slog.LevelWarn, warning)
	if len(warnings) != 1 {
		t.Fatalf("at half the maximum age the node logged %d half-age warnings, want 1", len(warnings))
	}
	if warnings[0].attrs["id"] != "01010101" || warnings[0].attrs["user"] != "ada" {
		t.Errorf("the half-age warning attrs are %v, want id 01010101 and user ada", warnings[0].attrs)
	}
	if fx.pinCount() != 1 {
		t.Fatalf("the half-age warning ended the pin; %d remain, want 1", fx.pinCount())
	}
	fx.pins.reap()
	if again := capture.with(slog.LevelWarn, warning); len(again) != 1 {
		t.Errorf("a second reap at the same age logged %d half-age warnings in all, want 1", len(again))
	}

	fx.clock.advance(15*time.Minute + time.Second)
	fx.pins.reap()
	if fx.pinCount() != 0 {
		t.Fatalf("past the maximum age %d pins remain, want 0", fx.pinCount())
	}
	ended := capture.with(slog.LevelInfo, "dump snapshot ended")
	if len(ended) != 1 {
		t.Fatalf("ending one pin logged %d 'dump snapshot ended' lines, want 1", len(ended))
	}
	for key, want := range map[string]string{"id": "01010101", "reason": "max_age", "age_seconds": "1801", "reads_served": "0"} {
		if got := ended[0].attrs[key]; got != want {
			t.Errorf("dump snapshot ended %s = %q, want %q", key, got, want)
		}
	}
}
