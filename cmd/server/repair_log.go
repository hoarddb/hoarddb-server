package main

import (
	"os"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/server"
)

// runRepairLog runs the offline log repair on the configured ring directory,
// refusing a directory of another release first. The discarded listing and the
// closing summary go to standard output.
func runRepairLog(cfg *config.Config, at string) error {
	if err := refuseOldReleaseDirectory(cfg); err != nil {
		return err
	}
	return server.RepairRingLog(cfg, at, os.Stdout)
}
