package config

import "testing"

// TestPipelineFramesDefaultIs16 pins the shipped read-ahead window. A window
// of 16 keeps a connection busy while earlier replies are still in flight,
// which a window of 4 does not for shallow reads, so a default change back to 4
// must be a deliberate edit here too.
// [GUARD: restore PipelineFrames: 4 in DefaultConfig]
func TestPipelineFramesDefaultIs16(t *testing.T) {
	if got := DefaultConfig().TCP.PipelineFrames; got != 16 {
		t.Fatalf("DefaultConfig().TCP.PipelineFrames = %d, want 16 (HOARDDB_TCP_PIPELINE_FRAMES default)", got)
	}
}
