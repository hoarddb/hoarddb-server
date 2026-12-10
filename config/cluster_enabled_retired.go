package config

import (
	"errors"
	"fmt"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

// cluster.enabled is retired: every node is a cluster member. The key and its variable are
// still read, only so a configuration written for an earlier release keeps starting (true) or
// is told why it cannot (false). The field stays on ClusterConfig for that, and Load makes it
// true for every start that gets past the refusal.

// errClusterEnabledFalse is the refusal of cluster.enabled false, from the file or from
// HOARDDB_CLUSTER_ENABLED.
var errClusterEnabledFalse = errors.New( //nolint:staticcheck // ST1005: the text names the fix and ends in a full stop like the other start-up refusals
	"cluster.enabled is false: this release has no node without a cluster. " +
		"Every node is a member, and a one-node cluster is what 'hoarddb-server' starts with no arguments. " +
		"Remove the line (or unset HOARDDB_CLUSTER_ENABLED) and start again.")

// clusterEnabledFileNotice and clusterEnabledEnvNotice are the one stderr line of a retired
// cluster.enabled: true, from the file and from the variable.
const (
	clusterEnabledFileNotice = "cluster.enabled is gone: every node is a cluster member. This line can be deleted from the configuration file."
	clusterEnabledEnvNotice  = envClusterEnabled + " is gone: every node is a cluster member. This variable can be unset."
)

// retiredKeyNotices is where the notice of a retired key is written. A variable so a test can
// read it; production writes to the process's stderr.
var retiredKeyNotices io.Writer = os.Stderr

// refuseClusterEnabledFalse refuses a configuration that asks for no cluster. It reads the
// merged value, so it covers the file, the variable and a configuration built in code.
func (c *Config) refuseClusterEnabledFalse() error {
	if !c.Cluster.Enabled {
		return errClusterEnabledFalse
	}
	return nil
}

// clusterEnabledInFile reports whether the configuration file names cluster.enabled. Defaults
// are applied before the file is decoded, so a true in the file cannot be told from the default
// without reading the file again (the same shadow decode as walPreallocateInFile).
func clusterEnabledInFile(yamlData []byte) bool {
	var raw struct {
		Cluster struct {
			Enabled *bool `yaml:"enabled"`
		} `yaml:"cluster"`
	}
	if len(yamlData) == 0 || yaml.Unmarshal(yamlData, &raw) != nil {
		return false
	}
	return raw.Cluster.Enabled != nil
}

// noteRetiredClusterEnabled writes the notice for each place that still says cluster.enabled.
func noteRetiredClusterEnabled(yamlData []byte) error {
	if clusterEnabledInFile(yamlData) {
		if _, err := fmt.Fprintln(retiredKeyNotices, clusterEnabledFileNotice); err != nil {
			return fmt.Errorf("write the cluster.enabled notice: %w", err)
		}
	}
	if os.Getenv(envClusterEnabled) != "" {
		if _, err := fmt.Fprintln(retiredKeyNotices, clusterEnabledEnvNotice); err != nil {
			return fmt.Errorf("write the %s notice: %w", envClusterEnabled, err)
		}
	}
	return nil
}
