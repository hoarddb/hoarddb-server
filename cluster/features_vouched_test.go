package cluster

import "testing"

// TestTheVouchedDeclarationReadIsALevel8Feature: the feature rides the level every 1.4 build already
// carries, so no state level moves for it; below the level the gate refuses and at it the gate opens.
func TestTheVouchedDeclarationReadIsALevel8Feature(t *testing.T) {
	if FeatureVouchedDeclarationRead.Level != 8 {
		t.Fatalf("the vouched declaration read is level %d, want 8", FeatureVouchedDeclarationRead.Level)
	}
	if err := RequireFeature(7, FeatureVouchedDeclarationRead); err == nil {
		t.Error("a cluster at version 7 carries the vouched declaration read")
	}
	if err := RequireFeature(8, FeatureVouchedDeclarationRead); err != nil {
		t.Errorf("a cluster at version 8 refuses the vouched declaration read: %v", err)
	}
}
