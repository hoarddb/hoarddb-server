package server

import (
	"strings"
	"testing"
)

// TestDeleteOfAMissingKeyReportsNotFound: deleting a key that is not
// there answers the same not-found result on a hash, a btree and a blob bucket,
// and deleting a key that is there still answers success. The answer says
// nothing was stored or removed (write_outcome not_applied), so a retry is known
// to be safe.
func TestDeleteOfAMissingKeyReportsNotFound(t *testing.T) {
	for _, bucketType := range []BucketType{BucketTypeHash, BucketTypeBTree, BucketTypeBlob} {
		t.Run(string(bucketType), func(t *testing.T) {
			s := newTestServer(t)
			createTestBucket(t, s, "app", "things", bucketType)

			missing, err := s.Delete(DeleteRequest{Database: "app", Bucket: "things", Key: "never-written"})
			if err != nil {
				t.Fatalf("Delete of a missing key: %v", err)
			}
			if missing.Success {
				t.Errorf("Delete of a missing key = %+v, want Success:false", missing)
			}
			if want := "not found"; !strings.Contains(missing.Message, want) {
				t.Errorf("message %q does not say %q", missing.Message, want)
			}
			if missing.WriteOutcome != outcomeNotApplied {
				t.Errorf("write_outcome = %q, want %q: nothing was removed", missing.WriteOutcome, outcomeNotApplied)
			}

			if bucketType == BucketTypeBlob {
				return
			}
			stored, err := s.Insert(InsertRequest{Database: "app", Bucket: "things", Key: "there", Data: map[string]interface{}{"n": 1}})
			if err != nil || !stored.Success {
				t.Fatalf("Insert = %+v, %v", stored, err)
			}
			removed, err := s.Delete(DeleteRequest{Database: "app", Bucket: "things", Key: "there"})
			if err != nil || !removed.Success {
				t.Fatalf("Delete of a stored key = %+v, %v, want success", removed, err)
			}
			again, err := s.Delete(DeleteRequest{Database: "app", Bucket: "things", Key: "there"})
			if err != nil || again.Success {
				t.Errorf("second Delete of the same key = %+v, %v, want the not-found result", again, err)
			}
		})
	}
}
