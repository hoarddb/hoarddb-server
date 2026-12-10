package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/config"
)

// oneNodeCluster is a started one-member cluster (cluster-always-on spec 7.3, step A3): the
// driver address a test dials, the root password the start generated, and the running node.
type oneNodeCluster struct {
	// DriverAddr is the node's driver port, where root and every later user log in.
	DriverAddr string
	// RootPassword is the password the start generated for root.
	RootPassword string
	// Service is the running node. Its cleanup stops it.
	Service *Service
}

// startOneNodeClusterForTest starts a one-member cluster the way a zero-config node starts one:
// a cluster-mode service on loopback, a data directory of
// its own and a generated root password, waited on until it serves, stopped by t.Cleanup. It is
// the fixture the ported cluster-off tests stand on.
func startOneNodeClusterForTest(t *testing.T) (oneNodeCluster, error) {
	t.Helper()
	ports := reserveNodePorts(t)
	password, err := generatedRootPassword()
	if err != nil {
		return oneNodeCluster{}, err
	}
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Server.NodeID = "node-a"
	cfg.Server.Listen = ports.ringAddr
	cfg.TCP.Listen = ports.driverAddr
	cfg.Cluster.Enabled = true
	// Metrics and audit bind or write addresses of their own, and a test fixture never needs
	// them; both stay off so the only ports are the two reserved here.
	cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		return oneNodeCluster{}, fmt.Errorf("NewService: %w", err)
	}
	// Registered before any step that can fail: a start that refuses after NewService (a bad root
	// password, a port taken) still stops the service and closes its data directory.
	t.Cleanup(func() {
		if err := qs.Stop(); err != nil {
			t.Errorf("stopping the one-node cluster fixture: %v", err)
		}
	})
	qs.driverListener, qs.internodeListener = ports.driver, ports.internode
	// cmd/server's root task: the cluster's first administrator comes from here, on the data
	// node the operator gave the password to.
	if err := qs.BootstrapUsers("root", password, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
		return oneNodeCluster{}, fmt.Errorf("BootstrapUsers: %w", err)
	}
	if err := qs.Start(); err != nil {
		return oneNodeCluster{}, fmt.Errorf("Start: %w", err)
	}
	cluster := oneNodeCluster{DriverAddr: ports.driverAddr, RootPassword: password, Service: qs}
	if err := cluster.awaitRootLogin(); err != nil {
		return oneNodeCluster{}, err
	}
	return cluster, nil
}

// generatedRootPassword returns the random password a fixture start gives root, so no two nodes
// on a test host share one.
func generatedRootPassword() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generating the root password: %w", err)
	}
	return "root-" + hex.EncodeToString(raw[:]), nil
}

// awaitRootLogin waits until the node serves a root login over its driver port: the root task
// creates the cluster's first administrator and its password key just after the start, so a dial
// is answered "this cluster has no users yet" for a moment.
func (c oneNodeCluster) awaitRootLogin() error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, err := ring.Dial(ctx, ring.Options{Addr: c.DriverAddr, User: "root", Password: c.RootPassword, Insecure: true})
		cancel()
		if err == nil {
			return client.Close()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("root could not log in on the driver port %s within 30 s, so the fixture is not serving: %w", c.DriverAddr, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestStartOneNodeClusterForTestComesUp is the fixture's own acceptance test: it must come up
// serving, so that a ported test needs nothing but the two facts it returns. Root logs in over
// the driver port and runs 'create database a3check' (the driver's CreateDatabase, the same
// request the CLI statement sends).
func TestStartOneNodeClusterForTestComesUp(t *testing.T) {
	cluster, err := startOneNodeClusterForTest(t)
	if err != nil {
		t.Fatalf("startOneNodeClusterForTest: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := ring.Dial(ctx, ring.Options{Addr: cluster.DriverAddr, User: "root", Password: cluster.RootPassword, Insecure: true})
	if err != nil {
		t.Fatalf("root could not log in on the driver port %s: %v", cluster.DriverAddr, err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("closing the root client: %v", err)
		}
	})
	if _, err := client.CreateDatabase(ctx, "a3check", 0); err != nil {
		t.Fatalf("create database a3check over the driver port: %v", err)
	}
}
