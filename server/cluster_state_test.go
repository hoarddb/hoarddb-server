package server

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestNewClusterWarnsOnTwoMemberCluster verifies the F-2 startup warning:
// a cluster with exactly two members gets a loud, explicit warning that
// losing either node permanently blocks all future membership changes
// (majority-of-2 is 2), while a single node or three-or-more members stays
// silent about it.
func TestNewClusterWarnsOnTwoMemberCluster(t *testing.T) {
	for _, tc := range []struct {
		name     string
		members  int
		wantWarn bool
	}{
		{"two members warns", 2, true},
		{"three members is silent", 3, false},
		{"single node is silent", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			token, err := GenerateClusterToken()
			if err != nil {
				t.Fatalf("generate cluster token: %v", err)
			}
			if err := SaveClusterToken(dir, ClusterToken{
				Token:     token,
				CreatedAt: time.Now(),
				ExpiresAt: time.Now().Add(time.Hour),
			}); err != nil {
				t.Fatalf("save cluster token: %v", err)
			}

			addrs := make([]string, tc.members)
			for i := range addrs {
				addrs[i] = fabricatedMemberAddr(t)
			}

			cfg := config.DefaultConfig()
			cfg.Storage.DataDir = dir
			cfg.Server.Listen = addrs[0]
			cfg.Server.NodeID = addrs[0]
			cfg.Server.ReplicationFactor = 1
			cfg.HashRing.SeedNodes = addrs

			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

			s := &Server{config: cfg, kv: openPositionTestStore(t, t.TempDir())}
			if _, err := NewCluster(s, cfg, logger); err != nil {
				t.Fatalf("NewCluster: %v", err)
			}

			gotWarn := strings.Contains(logs.String(), "exactly two members")
			if gotWarn != tc.wantWarn {
				t.Fatalf("members=%d: two-member warning present = %v, want %v\nlog output:\n%s",
					tc.members, gotWarn, tc.wantWarn, logs.String())
			}
		})
	}
}

// TestMemberListMatchesSelfByID is BUG-0318: a node whose seed entry names it
// by id is a listed member even when its listen address is a wildcard.
// normalizeAddr rewrites 0.0.0.0 to 127.0.0.1, so the address match can never
// find the advertised address in the seed list, and the id was not consulted.
func TestMemberListMatchesSelfByID(t *testing.T) {
	t.Run("listed by id with a wildcard listen address", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Server.Listen = "0.0.0.0:4433"
		cfg.Server.NodeID = "n1"
		cfg.HashRing.SeedNodes = []string{"n1@192.0.2.5:4433", "n2@192.0.2.6:4433"}

		self, err := selfNode(cfg)
		if err != nil {
			t.Fatalf("selfNode: %v", err)
		}
		if self.Addr != "127.0.0.1:4433" {
			t.Fatalf("precondition: wildcard listen normalised to %q, want 127.0.0.1:4433", self.Addr)
		}

		_, resolved, implicit, err := memberList(cfg, self)
		if err != nil {
			t.Fatalf("memberList: %v", err)
		}
		if implicit {
			t.Errorf("node %q listed by id in the seeds is implicit; want explicit membership", self.ID)
		}
		if resolved.ID != "n1" || resolved.Addr != "192.0.2.5:4433" {
			t.Errorf("resolved self = %+v, want the seed entry n1@192.0.2.5:4433", resolved)
		}
	})

	// The add-node first start: a wildcard node with its own id, not listed
	// yet, beside id@address seeds on other machines. 'join' on a member gives
	// it its address; BUG-0319's refusal must leave this path alone.
	t.Run("absent from the seeds stays implicit", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Server.Listen = "0.0.0.0:4433"
		cfg.Server.NodeID = "n9"
		cfg.HashRing.SeedNodes = []string{"n1@192.0.2.5:4433", "n2@192.0.2.6:4433"}

		self, err := selfNode(cfg)
		if err != nil {
			t.Fatalf("selfNode: %v", err)
		}
		if _, _, implicit, err := memberList(cfg, self); err != nil {
			t.Fatalf("memberList: %v", err)
		} else if !implicit {
			t.Error("a node absent from the seed list is not implicit; want implicit")
		}
	})
}

// TestMemberListWildcardListenHasNoPhantomMember is BUG-0319. normalizeAddr
// rewrites a wildcard listen address to 127.0.0.1, so a node whose seed entry
// names it by its real address never matches that entry: the ring held both
// the real-address entry and an implicit self on loopback, one member more
// than exists. A real listen address with a loopback seed for its own port is
// the same phantom the other way round. Each must be refused with the fix.
func TestMemberListWildcardListenHasNoPhantomMember(t *testing.T) {
	tests := []struct {
		name      string
		listen    string
		nodeID    string
		defaulted bool
		seeds     []string
		wantInErr []string
	}{
		{
			name:      "wildcard listen, plain seeds, node id defaulted to the hostname",
			listen:    "0.0.0.0:4433",
			nodeID:    "host-a",
			defaulted: true,
			seeds:     []string{"192.0.2.5:4433", "192.0.2.6:4433"},
			wantInErr: []string{"0.0.0.0:4433", "127.0.0.1:4433", "HOARDDB_NODE_ID", "<node-id>@<address>", "HOARDDB_LISTEN"},
		},
		{
			name:      "wildcard listen, plain seeds, explicit node id not listed",
			listen:    "0.0.0.0:4433",
			nodeID:    "n1",
			seeds:     []string{"192.0.2.5:4433", "192.0.2.6:4433"},
			wantInErr: []string{"0.0.0.0:4433", "HOARDDB_NODE_ID", "n1@<address>", "HOARDDB_LISTEN"},
		},
		{
			name:      "real listen address with a loopback seed for its own port",
			listen:    "192.0.2.5:4433",
			nodeID:    "host-a",
			defaulted: true,
			seeds:     []string{"127.0.0.1:4433", "192.0.2.6:4433"},
			wantInErr: []string{"127.0.0.1:4433", "192.0.2.5:4433", "HOARDDB_SEED_NODES"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.Server.Listen = tt.listen
			cfg.Server.NodeID = tt.nodeID
			cfg.Server.NodeIDDefaulted = tt.defaulted
			cfg.HashRing.SeedNodes = tt.seeds

			self, err := selfNode(cfg)
			if err != nil {
				t.Fatalf("selfNode: %v", err)
			}
			members, resolved, _, err := memberList(cfg, self)
			if err == nil {
				t.Fatalf("memberList accepted a phantom: %d members %v for %d seeds, self %+v",
					len(members), memberIDsOf(members), len(tt.seeds), resolved)
			}
			for _, want := range tt.wantInErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error does not name %q: %v", want, err)
				}
			}
		})
	}
}

// tokenTestCluster is the least a Cluster needs to check a presented cluster
// token against the one in its data directory.
func tokenTestCluster(t *testing.T, dataDir string) *Cluster {
	t.Helper()
	stored, err := LoadClusterToken(dataDir)
	if err != nil {
		t.Fatalf("LoadClusterToken: %v", err)
	}
	return &Cluster{
		s:      &Server{config: &config.Config{Storage: config.StorageConfig{DataDir: dataDir}}},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		token:  *stored,
	}
}

// TestClusterTokenSurvivesPastOldExpiry: the token a first start generates is
// the secret every member presents for the life of the cluster, so it is still
// accepted a day later. The file is moved past the 24 hours the first start
// used to stamp into it, which is the state a cluster founded on it reaches a
// day on; nothing reads the clock once the fix is in, so there is no clock to
// advance. A token file an earlier build wrote with an expires_at is honoured
// the same way, and an empty token is still refused.
func TestClusterTokenSurvivesPastOldExpiry(t *testing.T) {
	dataDir := t.TempDir()
	token, generated, err := InitClusterToken(dataDir)
	if err != nil || !generated {
		t.Fatalf("InitClusterToken = %v, generated %v", err, generated)
	}
	stored, err := LoadClusterToken(dataDir)
	if err != nil {
		t.Fatalf("LoadClusterToken: %v", err)
	}
	aDayOn := time.Now().Add(-25 * time.Hour)
	stored.CreatedAt = aDayOn.Add(-time.Hour)
	// What a first start of an earlier build wrote, a day and an hour ago: a
	// token stamped to expire 24 hours after it was made.
	stored.ExpiresAt = aDayOn
	if err := SaveClusterToken(dataDir, *stored); err != nil {
		t.Fatalf("SaveClusterToken: %v", err)
	}

	c := tokenTestCluster(t, dataDir)
	if !c.ValidateToken(token) {
		t.Fatal("a member presenting the cluster's generated token is refused a day after the first start")
	}
	if c.ValidateToken("") {
		t.Fatal("an empty cluster token was accepted")
	}

	fresh := t.TempDir()
	if _, _, err := InitClusterToken(fresh); err != nil {
		t.Fatalf("InitClusterToken: %v", err)
	}
	written, err := LoadClusterToken(fresh)
	if err != nil {
		t.Fatalf("LoadClusterToken: %v", err)
	}
	if !written.ExpiresAt.IsZero() {
		t.Fatalf("a first start stamps its cluster token to expire at %s; a standing cluster token must not expire", written.ExpiresAt)
	}
}

// TestRotatedClusterTokenIsRefusedAtAnyTime: replacing the token file is how a
// token is revoked, and removing the expiry must not keep a replaced token
// working. The old token is refused and the new one accepted, whatever expiry
// either file carries.
func TestRotatedClusterTokenIsRefusedAtAnyTime(t *testing.T) {
	dataDir := t.TempDir()
	old := ClusterToken{Token: strings.Repeat("a", 64), CreatedAt: time.Now()}
	if err := SaveClusterToken(dataDir, old); err != nil {
		t.Fatalf("SaveClusterToken: %v", err)
	}
	c := tokenTestCluster(t, dataDir)
	if !c.ValidateToken(old.Token) {
		t.Fatal("the current cluster token was refused")
	}

	replacement := ClusterToken{Token: strings.Repeat("b", 64), CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	if err := SaveClusterToken(dataDir, replacement); err != nil {
		t.Fatalf("SaveClusterToken (replacement): %v", err)
	}
	later := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(filepath.Join(dataDir, "cluster.token"), later, later); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	if !c.ValidateToken(replacement.Token) {
		t.Fatal("the replacement cluster token was refused")
	}
	if c.ValidateToken(old.Token) {
		t.Fatal("the replaced cluster token still works")
	}
}
