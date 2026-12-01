package cli

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// These tests install the process-wide slog default, so none of them calls t.Parallel.

// driverRecord builds a record the way the driver's slog.Warn calls do.
func driverRecord(message string, attrs ...any) slog.Record {
	record := slog.NewRecord(time.Now(), slog.LevelWarn, message, 0)
	record.Add(attrs...)
	return record
}

// logLine runs one record through the CLI's handler and returns what reached stderr.
func logLine(t *testing.T, entry string, record slog.Record) string {
	t.Helper()
	keepDefaultLogger(t)
	slog.SetDefault(slog.New(clientLogHandler(io.Discard, false)))
	var stderr bytes.Buffer
	installDriverLog(t.Context(), &stderr, entry)
	if err := slog.Default().Handler().Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	return stderr.String()
}

// TestDriverLogRewritesTheUntrustedMemberRecord: the driver's untrusted-member warning names
// Options.Fingerprints; the CLI line names the flag and the node that serves the member instead.
func TestDriverLogRewritesTheUntrustedMemberRecord(t *testing.T) {
	line := logLine(t, "entry:7433", driverRecord(driverUntrustedMessage,
		"member", "node-b", "address", "b:7433", "fix", "add its fingerprint to Options.Fingerprints"))
	want := "Member node-b at b:7433 is not pinned, so its documents are reached through entry:7433. " +
		"To reach it directly, pass -fingerprint once more with the fingerprint node-b printed when it started\n"
	if line != want {
		t.Fatalf("the line is %q, want %q", line, want)
	}
}

// TestDriverLogRewritesTheCapRecord: the connection-cap warning names the server setting, not
// Options.PoolSize.
func TestDriverLogRewritesTheCapRecord(t *testing.T) {
	line := logLine(t, "entry:7433", driverRecord(driverCapMessage,
		"address", "a:7433", "open", 3, "pool_size", 8, "fix", "To fix it, lower Options.PoolSize"))
	want := "The server at a:7433 admits no more connections from this host, so this command keeps to the 3 it has. " +
		"Close other hoarddb sessions on this host, or raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip) on the server\n"
	if line != want {
		t.Fatalf("the line is %q, want %q", line, want)
	}
}

// TestDriverLogHandsAnyOtherRecordToTheCommandsHandler: a record the CLI does not know goes to the
// handler that was the default before, unchanged, and the insecure record, which the CLI already
// warned about, prints nowhere.
func TestDriverLogHandsAnyOtherRecordToTheCommandsHandler(t *testing.T) {
	keepDefaultLogger(t)
	var logged, stderr bytes.Buffer
	slog.SetDefault(slog.New(clientLogHandler(&logged, false)))
	installDriverLog(t.Context(), &stderr, "entry:7433")
	handler := slog.Default().Handler()
	if err := handler.Handle(context.Background(), driverRecord("something new happened", "address", "a:1", "count", 2)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logged.String(), "something new happened") || !strings.Contains(logged.String(), "count=2") || stderr.Len() != 0 {
		t.Fatalf("the record reached the log as %q and stderr as %q", logged.String(), stderr.String())
	}
	logged.Reset()
	if err := handler.Handle(context.Background(), driverRecord(driverInsecureMessage,
		"address", "a:1", "presented", "SHA256:00", "reason", "ring.Options.Insecure, local development only")); err != nil {
		t.Fatal(err)
	}
	if logged.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("the insecure record printed %q and %q", logged.String(), stderr.String())
	}
}
