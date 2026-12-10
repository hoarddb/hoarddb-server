package server

import (
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

var metricsListeningLine = regexp.MustCompile(`msg="metrics HTTP server listening" address=(\S+)`)

// metricsCfg is the shipped default with the endpoint switched on and pointed
// where the test wants it.
func metricsCfg(listen string) *config.Config {
	cfg := config.DefaultConfig()
	cfg.Metrics.Enabled = true
	cfg.Metrics.Listen = listen
	return cfg
}

// TestMetricsEnabledWithNoListenNamesTheFix guards the second default that
// StartMetricsServer used to carry: with metrics on and no address, it bound
// 127.0.0.1:9090 silently, which is not the address the configuration page
// promises and hides a typo in metrics.listen.
func TestMetricsEnabledWithNoListenNamesTheFix(t *testing.T) {
	var logged syncBuffer
	logger := slog.New(slog.NewTextHandler(&logged, nil))

	err := StartMetricsServer(metricsCfg(""), logger, nil)
	if err == nil {
		t.Fatalf("metrics enabled with no listen address returned no error; the log says:\n%s", logged.String())
	}
	for _, want := range []string{"HOARDDB_METRICS_LISTEN", "HOARDDB_METRICS_ENABLED=false"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
}

// TestMetricsServerBindsBeforeItLogs guards that a metrics port already in use
// failed nowhere the caller could see: the listener was created inside the
// goroutine after the "listening" line, so the log named a listener that did
// not exist and the start reported success.
func TestMetricsServerBindsBeforeItLogs(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupying a port: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := taken.Close(); closeErr != nil {
			t.Errorf("closing the occupied listener: %v", closeErr)
		}
	})
	address := taken.Addr().String()

	var logged syncBuffer
	logger := slog.New(slog.NewTextHandler(&logged, nil))
	if err := StartMetricsServer(metricsCfg(address), logger, nil); err == nil {
		t.Fatalf("a metrics port already in use returned no error; the log says:\n%s", logged.String())
	} else {
		for _, want := range []string{address, "HOARDDB_METRICS_LISTEN", "HOARDDB_METRICS_ENABLED=false"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %s", err, want)
			}
		}
	}
	if strings.Contains(logged.String(), "metrics HTTP server listening") {
		t.Errorf("the server logged a listener on a port it does not hold:\n%s", logged.String())
	}
}

// TestTheMetricsServerAnswersOnTheAddressItLogged guards that the address in
// the line is the one that answers: it used to log the configured string, so
// an ephemeral port logged ":0" and nothing was reachable there.
func TestTheMetricsServerAnswersOnTheAddressItLogged(t *testing.T) {
	var logged syncBuffer
	logger := slog.New(slog.NewTextHandler(&logged, nil))
	if err := StartMetricsServer(metricsCfg("127.0.0.1:0"), logger, nil); err != nil {
		t.Fatalf("StartMetricsServer with an ephemeral port: %v", err)
	}

	var address string
	deadline := time.Now().Add(5 * time.Second)
	for address == "" && time.Now().Before(deadline) {
		if match := metricsListeningLine.FindStringSubmatch(logged.String()); match != nil {
			address = match[1]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if address == "" {
		t.Fatalf("no \"metrics HTTP server listening\" line with an address; the log says:\n%s", logged.String())
	}
	for _, path := range []string{"/live", "/metrics"} {
		resp, err := http.Get("http://" + address + path)
		if err != nil {
			t.Fatalf("the server logged %s but GET %s failed: %v", address, path, err)
		}
		status := resp.StatusCode
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("closing the %s response: %v", path, closeErr)
		}
		if status != http.StatusOK {
			t.Errorf("GET %s on the logged address %s answered %d, want 200", path, address, status)
		}
	}
}
