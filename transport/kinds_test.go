package transport

import "testing"

// TestLogSyncKindsAreFreshDataChannelBytes pins LOG_SYNC and LOG_SYNC_REPLY: 0x33 and 0x34 on the
// data channel, and no byte already given to another kind.
// Against: reusing 0x31 and 0x32, which are READ_INDEX_REQ and READ_INDEX_REPLY.
func TestLogSyncKindsAreFreshDataChannelBytes(t *testing.T) {
	if KindLogSync != 0x33 || KindLogSyncReply != 0x34 {
		t.Fatalf("log sync kinds are 0x%02x and 0x%02x, want 0x33 and 0x34", KindLogSync, KindLogSyncReply)
	}
	for _, kind := range []byte{KindLogSync, KindLogSyncReply} {
		if channel, ok := KindChannel(kind); !ok || channel != ChannelData {
			t.Errorf("kind 0x%02x is on %v (registered %v), want the data channel", kind, channel, ok)
		}
		if err := CheckKind(kind, ChannelControl); err == nil {
			t.Errorf("kind 0x%02x was accepted on the control channel", kind)
		}
	}
	if KindLogSync == KindReadIndexReq || KindLogSync == KindReadIndexReply || KindLogSyncReply == KindReadIndexReq || KindLogSyncReply == KindReadIndexReply {
		t.Error("a log sync kind reuses a read index byte")
	}
}
