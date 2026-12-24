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

// TestForwardRewriteKindsAreFreshDataChannelBytes pins FORWARD_REWRITE and FORWARD_REWRITE_REPLY:
// 0x35 and 0x36 on the data channel, and no byte already given to another kind.
// Against: reusing 0x33 and 0x34, which are LOG_SYNC and LOG_SYNC_REPLY, or the plain forward's bytes.
func TestForwardRewriteKindsAreFreshDataChannelBytes(t *testing.T) {
	if KindForwardRewrite != 0x35 || KindForwardRewriteReply != 0x36 {
		t.Fatalf("forward rewrite kinds are 0x%02x and 0x%02x, want 0x35 and 0x36", KindForwardRewrite, KindForwardRewriteReply)
	}
	for _, kind := range []byte{KindForwardRewrite, KindForwardRewriteReply} {
		if channel, ok := KindChannel(kind); !ok || channel != ChannelData {
			t.Errorf("kind 0x%02x is on %v (registered %v), want the data channel", kind, channel, ok)
		}
		if err := CheckKind(kind, ChannelControl); err == nil {
			t.Errorf("kind 0x%02x was accepted on the control channel", kind)
		}
		for _, taken := range []byte{KindLogSync, KindLogSyncReply, KindForwardWrite, KindForwardWriteReply, KindForwardRead, KindForwardReadReply} {
			if kind == taken {
				t.Errorf("kind 0x%02x reuses a byte another kind holds", kind)
			}
		}
	}
}
