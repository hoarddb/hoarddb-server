package cli

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// TestADropHandedToTheLoopIsShownWithItsFix: the server's answer to a drop that ran out of its
// caller's deadline after committing (BUG-1157) reaches the user whole, as BUCKET_DROPPING, and the
// commands it names parse as ring statements.
func TestADropHandedToTheLoopIsShownWithItsFix(t *testing.T) {
	text := `bucket "User" in database "app" is being dropped: the drop has committed, and because this request's deadline was close, this node's background loop is deleting the rest of its documents. Nothing is lost. Run 'drop bucket User in app' again to wait for it to finish (it is safe to repeat), or 'show buckets in app' to watch it leave the list; the name is free once it has`
	session, fake := u52Session()
	if _, err := u52Run(session, "create database app", "use app", "create bucket User { Name string }"); err != nil {
		t.Fatal(err)
	}
	fake.failures["DropBucket"] = &ring.Error{Code: ringwire.CodeBucketDropping, Message: text}
	_, err := u52Run(session, "drop bucket User in app")
	var failed *RingError
	if !errors.As(err, &failed) || failed.Code != "BUCKET_DROPPING" || failed.Message != text {
		t.Fatalf("the drop handed to the loop showed %#v, want BUCKET_DROPPING with the server's text", err)
	}
	if !strings.Contains(err.Error(), "safe to repeat") {
		t.Fatalf("the printed error %q lost the fix", err.Error())
	}
	for _, quoted := range []string{"drop bucket User in app", "show buckets in app"} {
		if _, err := Parse(quoted, ""); err != nil {
			t.Fatalf("the fix %q does not parse: %v", quoted, err)
		}
	}
}
