package server

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/transport"
)

// transportCollector exports the handshake, login and certificate series at scrape time. Every
// label comes from a closed list: the port is driver or internode, the reason is one of five
// words. Nothing is per bucket, account or address, and a scrape reads a few atomics.
type transportCollector struct {
	handshakeFailures *prometheus.Desc
	authFailures      *prometheus.Desc
	certExpiry        *prometheus.Desc
	expiry            float64
}

// newTransportMetrics builds the transport registry for the node's TLS identity, one per
// server. The certificate is parsed once, here: it cannot change while the process runs.
func newTransportMetrics(identity *tls.Config) (*prometheus.Registry, error) {
	leaf, err := x509.ParseCertificate(identity.Certificates[0].Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("reading the expiry of the node's TLS certificate: %w; restore keys/server.crt from a backup of this data directory, or move keys/server.key and keys/server.crt aside to generate a new identity and give its fingerprint to every node and client that pinned the old one", err)
	}
	collector := &transportCollector{
		handshakeFailures: prometheus.NewDesc("hoarddb_tls_handshake_failures_total", "Connections that failed the TLS handshake (internode: also sent no valid first bytes) since the process started, by port: driver or internode.", []string{"port"}, nil),
		authFailures:      prometheus.NewDesc("hoarddb_auth_failures_total", "Refused logins on the driver port since the process started, by reason: bad_credentials, unknown_account, rate_limited, malformed, other. No account or address is recorded.", []string{"reason"}, nil),
		certExpiry:        prometheus.NewDesc("hoarddb_tls_certificate_expiry_timestamp_seconds", "When the node's TLS identity certificate expires, in Unix seconds. The certificate is not renewed by the server.", nil, nil),
		expiry:            float64(leaf.NotAfter.Unix()),
	}
	registry := prometheus.NewRegistry()
	if err := registry.Register(collector); err != nil {
		return nil, fmt.Errorf("registering the transport collector: %w", err)
	}
	return registry, nil
}

// Describe sends the collector's descriptors.
func (c *transportCollector) Describe(descs chan<- *prometheus.Desc) {
	descs <- c.handshakeFailures
	descs <- c.authFailures
	descs <- c.certExpiry
}

// Collect reads the counters once and sends the series.
func (c *transportCollector) Collect(metrics chan<- prometheus.Metric) {
	driver, internode := transport.HandshakeFailures()
	metrics <- prometheus.MustNewConstMetric(c.handshakeFailures, prometheus.CounterValue, float64(driver), "driver")
	metrics <- prometheus.MustNewConstMetric(c.handshakeFailures, prometheus.CounterValue, float64(internode), "internode")
	counts := transport.AuthFailures()
	for i, reason := range transport.AuthFailureReasonNames {
		metrics <- prometheus.MustNewConstMetric(c.authFailures, prometheus.CounterValue, float64(counts[i]), reason)
	}
	metrics <- prometheus.MustNewConstMetric(c.certExpiry, prometheus.GaugeValue, c.expiry)
}
