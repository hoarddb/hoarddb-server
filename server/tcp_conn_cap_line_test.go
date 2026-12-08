package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

func TestTCPConnCapLineNamesCapAndSource(t *testing.T) {
	t.Setenv("HOARDDB_TCP_MAX_CONNS_PER_IP", "")
	cases := []struct {
		name string
		cap  int
		env  string
		want string
	}{
		{"default", 64, "", "TCP driver listener allows at most 64 connections per client address (built-in default). To change it, set HOARDDB_TCP_MAX_CONNS_PER_IP or tcp.max_conns_per_ip in the config file."},
		{"env", 256, "256", "TCP driver listener allows at most 256 connections per client address (set by HOARDDB_TCP_MAX_CONNS_PER_IP). To change it, set HOARDDB_TCP_MAX_CONNS_PER_IP or tcp.max_conns_per_ip in the config file."},
		{"file", 128, "", "TCP driver listener allows at most 128 connections per client address (set by tcp.max_conns_per_ip in the config file). To change it, set HOARDDB_TCP_MAX_CONNS_PER_IP or tcp.max_conns_per_ip in the config file."},
		{"off", 0, "0", "TCP driver listener has no per-address connection cap (set by HOARDDB_TCP_MAX_CONNS_PER_IP). To set one, use HOARDDB_TCP_MAX_CONNS_PER_IP or tcp.max_conns_per_ip in the config file."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv("HOARDDB_TCP_MAX_CONNS_PER_IP", tc.env)
			}
			cfg := config.DefaultConfig()
			cfg.TCP.MaxConnsPerIP = tc.cap
			if got := tcpConnCapLine(cfg); got != tc.want {
				t.Errorf("tcpConnCapLine = %q, want %q", got, tc.want)
			}
		})
	}
	if !strings.Contains(tcpConnCapLine(config.DefaultConfig()), "64") {
		t.Error("the default config must report the 64 default")
	}
}
