package cli

import (
	"context"

	"github.com/hoarddb/hoarddb-go/ring"
)

func openDriverSnapshot(ctx context.Context, client *ring.Client, databases []string) (dumpSnapshot, error) {
	opened, err := client.OpenDumpSnapshot(ctx, databases)
	return dumpSnapshot{ID: opened.ID, Idle: opened.Idle}, err
}

func keepDriverSnapshot(ctx context.Context, client *ring.Client, id [16]byte) error {
	_, err := client.KeepDumpSnapshot(ctx, id)
	return err
}

func closeDriverSnapshot(ctx context.Context, client *ring.Client, id [16]byte) error {
	_, err := client.CloseDumpSnapshot(ctx, id)
	return err
}

// bucketReads is the bucket through the snapshot, or as it is now for the all-zero id of no snapshot.
func bucketReads(bucket *ring.Bucket, snapshot [16]byte) dumpBucketReads {
	if snapshot == ([16]byte{}) {
		return bucket
	}
	return bucket.Through(snapshot)
}
