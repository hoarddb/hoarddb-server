package server

import (
	"crypto/tls"
	"crypto/x509"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

func gatherTransportMetrics(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	registry, err := newTransportMetrics(cfg)
	if err != nil {
		t.Fatalf("newTransportMetrics: %v", err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var out strings.Builder
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			out.WriteString(family.GetName())
			for _, label := range metric.GetLabel() {
				out.WriteString(" " + label.GetName() + "=" + label.GetValue())
			}
			out.WriteString("\n")
		}
	}
	return out.String()
}

// TestCertificateExpiryIsTheCertificateNotAfter: the gauge is the identity certificate's NotAfter
// in Unix seconds.
func TestCertificateExpiryIsTheCertificateNotAfter(t *testing.T) {
	cfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	registry, err := newTransportMetrics(cfg)
	if err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var got float64
	for _, family := range families {
		if family.GetName() == "hoarddb_tls_certificate_expiry_timestamp_seconds" {
			got = family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	if got != float64(leaf.NotAfter.Unix()) {
		t.Fatalf("gauge = %v, want %d", got, leaf.NotAfter.Unix())
	}
}

// TestNoAuthSeriesCarriesAnAddressOrAnAccount: the only labels are port and reason, and the
// reason values are the closed list.
func TestNoAuthSeriesCarriesAnAddressOrAnAccount(t *testing.T) {
	cfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	text := gatherTransportMetrics(t, cfg)
	for _, banned := range []string{"host=", "addr=", "user=", "account=", "ip="} {
		if strings.Contains(text, banned) {
			t.Errorf("scrape carries a %q label:\n%s", banned, text)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		if strings.HasPrefix(line, "hoarddb_auth_failures_total") {
			reason := strings.TrimPrefix(line, "hoarddb_auth_failures_total reason=")
			if !slices.Contains(transport.AuthFailureReasonNames[:], reason) {
				t.Errorf("reason %q is outside the closed list", reason)
			}
		}
	}
	if strings.Count(text, "hoarddb_auth_failures_total") != len(transport.AuthFailureReasonNames) {
		t.Errorf("want one series per reason:\n%s", text)
	}
	if strings.Count(text, "hoarddb_tls_handshake_failures_total") != 2 {
		t.Errorf("want driver and internode series:\n%s", text)
	}
}
