package server

import (
	"fmt"
	"os"

	"github.com/hoarddb/hoarddb-server/config"
)

const tcpConnCapEnv = "HOARDDB_TCP_MAX_CONNS_PER_IP"

// tcpConnCapLine is the INFO the driver listener logs at start so an operator
// sees the per-address connection cap and where it came from without reading
// the environment (BUG-0948). The source is inferred: the variable wins over
// the file, and a value equal to the built-in default is reported as the
// default.
func tcpConnCapLine(cfg *config.Config) string {
	limit := cfg.TCP.MaxConnsPerIP
	source := "built-in default"
	switch {
	case os.Getenv(tcpConnCapEnv) != "":
		source = "set by " + tcpConnCapEnv
	case limit != config.DefaultConfig().TCP.MaxConnsPerIP:
		source = "set by tcp.max_conns_per_ip in the config file"
	}
	if limit <= 0 {
		return fmt.Sprintf("TCP driver listener has no per-address connection cap (%s). To set one, use %s or tcp.max_conns_per_ip in the config file.", source, tcpConnCapEnv)
	}
	return fmt.Sprintf("TCP driver listener allows at most %d connections per client address (%s). To change it, set %s or tcp.max_conns_per_ip in the config file.", limit, source, tcpConnCapEnv)
}
