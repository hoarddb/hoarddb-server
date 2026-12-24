package config

import (
	"fmt"
	"os"
	"strings"
)

// removedClusterKey is a cluster key that no longer exists. It never did anything: the
// cluster runs on its committed values, which start at a compiled-in default and change
// only through the test harness (BUG-0838). Before the first release there is no alias,
// so a start that still sets one is refused instead of ignoring it.
type removedClusterKey struct {
	// key is the path in the configuration file, env its variable.
	key, env string
}

// removedClusterKeys lists the removed keys in the order the refusal reports them.
var removedClusterKeys = []removedClusterKey{
	{"cluster.heartbeat_ms", "HOARDDB_CLUSTER_HEARTBEAT_MS"},
	{"cluster.step_down_ms", "HOARDDB_CLUSTER_STEP_DOWN_MS"},
	{"cluster.failover_ms", "HOARDDB_CLUSTER_FAILOVER_MS"},
	{"cluster.dead_ms", "HOARDDB_CLUSTER_DEAD_MS"},
	{"cluster.probe_interval_ms", "HOARDDB_CLUSTER_PROBE_INTERVAL_MS"},
	{"cluster.probe_timeout_ms", "HOARDDB_CLUSTER_PROBE_TIMEOUT_MS"},
	{"cluster.probe_failures", "HOARDDB_CLUSTER_PROBE_FAILURES"},
	{"cluster.stale_reads", "HOARDDB_CLUSTER_STALE_READS"},
}

// removedClusterKeyPosition is the sentence both refusals share: what is true now.
const removedClusterKeyPosition = "the cluster's lease, failure-detection and stale-read values are fixed in this release " +
	"(the values are on the defaults page) and no setting changes them"

// removedClusterFileKey returns the refusal for a configuration file key in the cluster
// section that was removed, or "" when the key is not one of them.
func removedClusterFileKey(path, line, key string) string {
	for _, removed := range removedClusterKeys {
		if removed.key == "cluster."+key {
			return fmt.Sprintf("Key %q (config file %q, line %s) is not a setting: %s. Remove it from the configuration file, then restart this node.",
				removed.key, path, line, removedClusterKeyPosition)
		}
	}
	return ""
}

// refuseRemovedClusterEnv returns an error naming every removed cluster variable that is
// set to a non-empty value, or nil.
func refuseRemovedClusterEnv() error {
	var problems []string
	for _, removed := range removedClusterKeys {
		if os.Getenv(removed.env) == "" {
			continue
		}
		problems = append(problems, fmt.Sprintf("Key %q is set through %s, but %s. Unset %s, then restart this node.",
			removed.key, removed.env, removedClusterKeyPosition, removed.env))
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("environment: %s", strings.Join(problems, "\n"))
}

// removedSeedKey is a hash_ring key that no longer exists: a node is not started with its
// peers' keys. The replacement is a start-up key id and a member's `join ... --key-id`, so the
// key is refused by name rather than ignored, for the file and the environment.
type removedSeedKey struct {
	// key is the path in the configuration file, env its variable.
	key, env, reason string
}

// removedSeedKeys lists the removed hash_ring keys in the order the refusal reports them.
var removedSeedKeys = []removedSeedKey{
	{
		key: "hash_ring.seed_fingerprints",
		env: "HOARDDB_SEED_FINGERPRINTS",
		reason: "a node is no longer started with its peers' keys: it prints its own key id at start-up and a member admits it " +
			"with 'join <node>@<host:port> --key-id <key id>'. List the nodes in hash_ring.seed_nodes (HOARDDB_SEED_NODES) without fingerprints, " +
			"and start the node with --cluster-identity SHA256:<the cluster identity a member prints at start-up> " +
			"(or without it, to join the first cluster that admits it)",
	},
}

// removedSeedFileKey returns the refusal for a configuration file key in the hash_ring section
// that was removed, or "" when the key is not one of them.
func removedSeedFileKey(path, line, key string) string {
	for _, removed := range removedSeedKeys {
		if removed.key == "hash_ring."+key {
			return fmt.Sprintf("Key %q (config file %q, line %s) is no longer a setting: %s. Remove it from the configuration file (and unset %s), then restart this node.",
				removed.key, path, line, removed.reason, removed.env)
		}
	}
	return ""
}

// refuseSeedFingerprintsEnv returns an error naming the removed peer-key variable when it is set,
// or nil.
func refuseSeedFingerprintsEnv() error {
	for _, removed := range removedSeedKeys {
		if os.Getenv(removed.env) == "" {
			continue
		}
		return fmt.Errorf("environment: %s", fmt.Sprintf("Key %q is set through %s, but it is no longer a setting: %s. Unset %s, then restart this node.",
			removed.key, removed.env, removed.reason, removed.env))
	}
	return nil
}

// removedTCPKey is a tcp key that no longer exists: nodes talk on the peer port only, and no
// node binds the earlier node-to-node listener. Before the first release there is no alias, so a
// start that still sets it is refused by name rather than ignored, for the file and the environment.
type removedTCPKey struct {
	// key is the path in the configuration file, env its variable.
	key, env, reason string
}

// removedTCPKeys lists the removed tcp keys in the order the refusal reports them.
var removedTCPKeys = []removedTCPKey{
	{
		key: "tcp.internode_listen",
		env: "HOARDDB_TCP_INTERNODE_LISTEN",
		reason: "nodes reach each other on the peer port only (server.listen, HOARDDB_LISTEN, or cluster.listen when it is set), " +
			"and this build binds no separate node-to-node port. Close the port it named in your firewall",
	},
}

// removedTCPFileKey returns the refusal for a configuration file key in the tcp section that was
// removed, or "" when the key is not one of them.
func removedTCPFileKey(path, line, key string) string {
	for _, removed := range removedTCPKeys {
		if removed.key == "tcp."+key {
			return fmt.Sprintf("Key %q (config file %q, line %s) is no longer a setting: %s. Remove it from the configuration file (and unset %s), then restart this node.",
				removed.key, path, line, removed.reason, removed.env)
		}
	}
	return ""
}

// refuseRemovedTCPEnv returns an error naming a removed tcp variable that is set, or nil.
func refuseRemovedTCPEnv() error {
	for _, removed := range removedTCPKeys {
		if os.Getenv(removed.env) == "" {
			continue
		}
		return fmt.Errorf("environment: %s", fmt.Sprintf("Key %q is set through %s, but it is no longer a setting: %s. Unset %s, then restart this node.",
			removed.key, removed.env, removed.reason, removed.env))
	}
	return nil
}

// removedAuthKey is an auth setting that only shaped login tokens, or the work factor. A login
// is a challenge-response exchange now and nothing it opens expires, so the setting has nothing
// to change. Before the first release there is no alias, so a start
// that still sets one is refused instead of ignoring it.
type removedAuthKey struct {
	// key is the path in the configuration file, env its variable ("" when it had none).
	key, env string
	// reason says what is true now, without repeating "no longer a setting".
	reason string
}

const removedTokenReason = "logins are a challenge-response exchange now, and no login token exists to expire or refresh"

// removedArgon2Reason says why the work-factor keys went: every client
// derives at fixed constants, so a configured work factor could only make an unknown name's
// challenge differ from a real account's and enumerate names.
const removedArgon2Reason = "every password is derived at the work factor every hoarddb client uses (Argon2id, 64 MiB, 3 passes, 4 lanes, a 16-byte salt, a 32-byte key), " +
	"so a node-chosen one could only make an unknown user's login challenge look different from a real account's"

// removedAuthKeys lists the removed keys in the order the refusal reports them.
var removedAuthKeys = []removedAuthKey{
	{"auth.token_expiry_hours", "", removedTokenReason},
	{"auth.token_ttl_seconds", "HOARDDB_TOKEN_TTL", removedTokenReason},
	{"auth.token_max_lifetime_hours", "HOARDDB_TOKEN_MAX_LIFETIME", removedTokenReason},
	{"auth.auth_skew_seconds", "HOARDDB_AUTH_SKEW", "it was the clock leeway on a token's expiry, and no token exists"},
	{"auth.auth_keyring_window_seconds", "HOARDDB_AUTH_KEYRING_WINDOW",
		"it only kept the previous token-signing key valid after a rotation; the cluster's password key peppers every password and no setting changes it"},
	{"auth.argon2_memory", "", removedArgon2Reason},
	{"auth.argon2_iterations", "", removedArgon2Reason},
	{"auth.argon2_parallelism", "", removedArgon2Reason},
	{"auth.argon2_salt_length", "", removedArgon2Reason},
	{"auth.argon2_hash_length", "", removedArgon2Reason},
	{"auth.auth_config_max_staleness_seconds", "HOARDDB_AUTH_CONFIG_MAX_STALENESS", removedAuthPushReason},
	{"auth.auth_master_retry_seconds", "HOARDDB_AUTH_MASTER_RETRY", removedAuthPushReason},
}

// removedAuthPushReason says why the two settings of the old replicated mode's user-config
// push went: this release has no master to trail and no push to retry. A ring node serves logins
// from the cluster's replicated user table, and a node without a cluster is its own master.
const removedAuthPushReason = "it only tuned the earlier replicated mode's push of the user configuration to a master, and this release has no master to trail " +
	"and no push to retry: a ring node serves logins from the cluster's user table, and a node without a cluster is its own master"

// removedAuthFileKey returns the refusal for a configuration file key in the auth section
// that was removed, or "" when the key is not one of them.
func removedAuthFileKey(path, line, key string) string {
	for _, removed := range removedAuthKeys {
		if removed.key == "auth."+key {
			if removed.env != "" {
				return fmt.Sprintf("Key %q (config file %q, line %s) is no longer a setting: %s. Remove it from the configuration file (and unset %s), then restart this node.",
					removed.key, path, line, removed.reason, removed.env)
			}
			return fmt.Sprintf("Key %q (config file %q, line %s) is no longer a setting: %s. Remove it from the configuration file, then restart this node.",
				removed.key, path, line, removed.reason)
		}
	}
	return ""
}

// refuseRemovedAuthEnv returns an error naming every removed auth variable that is set to a
// non-empty value, or nil.
func refuseRemovedAuthEnv() error {
	var problems []string
	for _, removed := range removedAuthKeys {
		if removed.env == "" || os.Getenv(removed.env) == "" {
			continue
		}
		problems = append(problems, fmt.Sprintf("Key %q is set through %s, but it is no longer a setting: %s. Unset %s, then restart this node.",
			removed.key, removed.env, removed.reason, removed.env))
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("environment: %s", strings.Join(problems, "\n"))
}
