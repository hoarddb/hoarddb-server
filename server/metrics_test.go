// Package server — metrics tests.
package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheBucketOperationsSeriesIsGone: hoarddb_bucket_operations_total counted exactly what
// hoarddb_requests_total counts, one for one, in the same wrapper and with the same label, so
// the ring verb counter replaced it. The frame counter still moves for a frame through
// InstrumentHandler, and the duplicate family no longer exists.
// Break test: register bucketOpsTotal again in metrics.go, or stop counting requestsTotal.
func TestTheBucketOperationsSeriesIsGone(t *testing.T) {
	handler := func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		return &transport.Frame{Opcode: transport.OpPut}, nil
	}

	wrapped := InstrumentHandler(handler)
	ctx := context.Background()

	before := readMetric("hoarddb_requests_total")
	for i := 0; i < 5; i++ {
		if _, err := wrapped(ctx, &transport.Frame{Opcode: transport.OpPut}); err != nil {
			t.Fatalf("wrapped(ctx, frame): %v", err)
		}
	}

	if moved := readMetric("hoarddb_requests_total") - before; moved < 5 {
		t.Errorf("hoarddb_requests_total moved by %v for 5 frames through InstrumentHandler, want at least 5", moved)
	}
	if hasMetricFamily(t, "hoarddb_bucket_operations_total") {
		t.Error("the default registry still exposes hoarddb_bucket_operations_total: it counted what hoarddb_requests_total counts, one for one")
	}
}

// TestHealthEndpointReturnsOK verifies /health answers 200 with a JSON verdict
// for a healthy node. TestHealthProbeFollowsHealthCheck covers the 503.
// Break test: in metrics.go's /health handler, answer 503 for a healthy node.
func TestHealthEndpointReturnsOK(t *testing.T) {
	mux := newMetricsMux(newTestServer(t))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/health", nil)
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("/health: expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"healthy":true`) {
		t.Errorf("/health: expected healthy true in body, got %s", rec.Body.String())
	}
}

// TestReadyEndpointReturnsOKWhenReady verifies /ready returns 200 when the server is initialized and healthy.
// Break test: in metrics.go's /ready handler, change the final success response
// (after the nil checks and the health verdict pass) away from 200/"ready".
func TestReadyEndpointReturnsOKWhenReady(t *testing.T) {
	mux := newMetricsMux(newTestServer(t))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/ready", nil)
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("/ready (ready): expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "ready") {
		t.Errorf("/ready (ready): expected 'ready' in body, got %s", rec.Body.String())
	}
}

// TestReadyEndpointReturnsUnavailableWhenServerNil verifies /ready returns 503 when server not initialized.
// Break test: in metrics.go's /ready handler, comment out the server == nil check.
func TestReadyEndpointReturnsUnavailableWhenServerNil(t *testing.T) {
	mux := newMetricsMux(nil) // explicitly nil

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/ready", nil)
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("/ready (server nil): expected 503, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "server not initialized") {
		t.Errorf("/ready (server nil): expected 'server not initialized' in body, got %s", rec.Body.String())
	}
}

// TestReadyEndpointReturnsUnavailableWhenAuthNil verifies /ready returns 503 when auth not initialized.
// Break test: in metrics.go's /ready handler, comment out the server.auth == nil check.
func TestReadyEndpointReturnsUnavailableWhenAuthNil(t *testing.T) {
	mux := newMetricsMux(&Server{
		auth: nil, // explicitly nil
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/ready", nil)
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("/ready (auth nil): expected 503, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "auth not initialized") {
		t.Errorf("/ready (auth nil): expected 'auth not initialized' in body, got %s", rec.Body.String())
	}
}

// hasMetricFamily reports whether the default registry exposes a counter family of this name,
// whether or not a series of it has been observed.
func hasMetricFamily(t *testing.T, name string) bool {
	t.Helper()
	gathered, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering the default registry: %v", err)
	}
	for _, family := range gathered {
		if family.GetName() == name {
			return true
		}
	}
	return false
}

// readMetric scrapes the Prometheus registry and sums every label series of
// the named counter family. A full-package test run leaves other op-labeled
// series in hoarddb_requests_total from earlier tests, so reading only the
// first series Gather returns can pick a series this test never touches.
func readMetric(name string) float64 {
	gather, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return 0
	}

	var sum float64
	for _, mf := range gather {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if m.Counter != nil && m.Counter.Value != nil {
				sum += *m.Counter.Value
			}
		}
	}
	return sum
}
