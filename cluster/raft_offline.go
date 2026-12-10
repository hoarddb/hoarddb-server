package cluster

import (
	"fmt"
	"path/filepath"

	hraft "github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

// The calls of an offline open: a stopped node's Raft opened alone, with no supervisors, to commit
// one entry and close again (the one-voter password reset). They add nothing a running node uses.

// AwaitLeadership waits until this node leads its own group, which a sole voter does at a quorum
// of one. It returns the error of waiting too long when the node is not the only voter or another
// process holds the data directory.
func (r *Raft) AwaitLeadership() error { return r.waitForLeadership() }

// AwaitApplied waits until the state machine has applied every entry in the log, so State and
// Users read what the cluster had committed when it stopped.
func (r *Raft) AwaitApplied() error {
	if err := r.raft.Barrier(raftApplyTimeout).Error(); err != nil {
		return fmt.Errorf("wait for the log to be applied: %w", err)
	}
	return nil
}

// ConfiguredVoterIDs lists the servers the library's Raft configuration counts as voters. It is
// the list that elects a leader, which the committed member rows can lag behind.
func (r *Raft) ConfiguredVoterIDs() ([]string, error) {
	conf, err := r.configuration()
	if err != nil {
		return nil, err
	}
	var voters []string
	for _, server := range conf.Servers {
		if server.Suffrage == hraft.Voter {
			voters = append(voters, string(server.ID))
		}
	}
	return voters, nil
}

// ProbeRaftLock opens the Raft log under dir with a timeout, when it exists, and closes it again.
// A log whose file lock another process holds answers an error that matches bbolt's timeout
// instead of waiting for ever, as OpenRaft would. RaftStateOnDisk does not do this when a snapshot
// exists, so an offline open asks here first.
func ProbeRaftLock(dir string) error {
	dbPath := filepath.Join(dir, "raft", "raft.db")
	exists, err := pathExists(dbPath)
	if err != nil || !exists {
		return err
	}
	handle, err := bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: raftStateOpenTimeout})
	if err != nil {
		return fmt.Errorf("opening the raft log %s (is another process running on this ring directory?): %w", dbPath, err)
	}
	if err := handle.Close(); err != nil {
		return fmt.Errorf("closing the raft log %s: %w", dbPath, err)
	}
	return nil
}
