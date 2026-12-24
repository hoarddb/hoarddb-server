package wire

import "testing"

// TestARestartDoesNotReportAMintAndReadsTheIdentityOnDisk (BUG-1122): the start-up warning and
// the cluster identity of a restarted founder come from what the open found, not from the state
// it has applied. A fresh directory's open reports the mint; a restart reports none and reads the
// identity its directory recorded, which is what a start prints while its state is still empty.
// [BREAK: MintedAtOpen asks the state's sequence, so the restart reads as a mint]
func TestARestartDoesNotReportAMintAndReadsTheIdentityOnDisk(t *testing.T) {
	dir := t.TempDir()
	founder := s0OpenClusterNode(t, dir, nil)
	if !founder.MintedAtOpen() {
		t.Fatal("a fresh directory's open does not report that it minted the cluster")
	}
	anchor := founder.State().AnchorKeyID()
	if anchor == "" {
		t.Fatal("a freshly minted cluster's committed state holds no identity")
	}
	if err := founder.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := s0OpenClusterNode(t, dir, nil)
	if restarted.MintedAtOpen() {
		t.Error("a restart reports that it minted the cluster: an operator with data would be told to empty the data directory")
	}
	if recorded := restarted.ClusterIdentityOnDisk(); recorded != anchor {
		t.Errorf("the restarted node reads identity %q from its directory, want %q", recorded, anchor)
	}
}
