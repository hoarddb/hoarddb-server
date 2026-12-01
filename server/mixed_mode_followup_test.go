package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ring"
)

// The follow-ups to the mixed-mode refusal: the three paths the
// first fix left open, by which a sealed node's document still reached a
// plaintext node's disk, the two regressions it introduced, and the tests that
// kill the mutants its own tests let live.

// writeConfirmedMembership writes the epoch-1 membership record of cfg's seed
// list, not bootstrapped, into its data directory before the node starts.
func writeConfirmedMembership(t *testing.T, cfg *config.Config) {
	t.Helper()
	members := make([]ring.Node, 0, len(cfg.HashRing.SeedNodes))
	for _, seed := range cfg.HashRing.SeedNodes {
		member, err := parseMember(seed)
		if err != nil {
			t.Fatalf("parsing seed %q: %v", seed, err)
		}
		members = append(members, member)
	}
	if err := saveMembershipRecord(membershipPathFor(cfg.Storage.DataDir),
		membershipRecordOf(membershipState{epoch: InitialEpoch, members: members})); err != nil {
		t.Fatalf("writing a confirmed membership record: %v", err)
	}
}

// TestRequireVoterRefusesAPlaintextProposer kills the mutant that removes the
// proposer check: the newcomer is sealed, so nothing but the proposer's own
// store can refuse this vote.
func TestRequireVoterRefusesAPlaintextProposer(t *testing.T) {
	// The require node exchanges no membership with the plaintext one, so
	// neither founder can ever have its seed view confirmed by agreement (2 of
	// 2), and the fixture waits for that (join-freeze spec §5.4). This test is
	// about the vote, so both start from a confirmed membership record — what a
	// data directory from before the bootstrapped mark holds.
	modes := []string{"", "require"}
	tc := newTestClusterWith(t, len(modes), 1, func(index int, cfg *config.Config) {
		cfg.Server.AutoRebalance = false
		if modes[index] != "" {
			sealNode(t, cfg, modes[index], byte(0x40+0x10*index))
		}
		writeConfirmedMembership(t, cfg)
	})
	defer tc.stop()
	ports := reserveNodePorts(t)
	startJoinTarget(t, tc, ports, tc.token, func(cfg *config.Config) {
		cfg.Server.AutoRebalance = false
		sealNode(t, cfg, "on", 0x90)
	})
	voter := tc.nodes[1].server.core.cluster
	newcomer := ports.ringNode()
	proposed := append(append([]ring.Node{}, voter.Members()...), newcomer)
	_, err := voter.acceptMembershipChange(acceptRequestOf(tc.addrs[0], InitialEpoch+1, proposed,
		Peer{ID: newcomer.ID, Addr: newcomer.Addr}))
	if err == nil {
		t.Fatalf("a voter in encryption.mode=require accepted a membership change proposed by the plaintext member %s", tc.addrs[0])
	}
	t.Logf("vote refused with: %v", err)
	for _, want := range []string{tc.addrs[0], "encryption.mode=require", "is not encrypted"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q", want)
		}
	}
	if voter.Epoch() != InitialEpoch {
		t.Errorf("the refused vote moved the voter to epoch %d", voter.Epoch())
	}
}
