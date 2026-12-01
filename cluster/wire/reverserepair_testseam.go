package wire

import (
	"context"
	"fmt"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// DropReverseDocumentForTest deletes the reverse-index document of bucketID from this node's own
// store only, standing in for a document lost on one member while another copy keeps it. A test
// seam: a server never calls it.
func (n *Node) DropReverseDocumentForTest(db string, bucketID uint64) error {
	dbID, err := n.database(context.Background(), db)
	if err != nil {
		return err
	}
	encID, err := store.EncodeComponent(idBytes(bucketID))
	if err != nil {
		return fmt.Errorf("encoding bucket id %s: %w", id16(bucketID), err)
	}
	slot := storage.SlotOf(storage.PlacementKey(db, systemBucketName, encID))
	prefix := storage.Key(slot, dbID, store.BucketsBucketID, storage.NSDocuments, encID)
	snapshot := n.kv.NewSnapshot()
	var keys [][]byte
	iter := snapshot.NewIterator(storage.DocumentIterOptions(prefix))
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) < len(prefix) || string(key[:len(prefix)]) != string(prefix) {
			break
		}
		keys = append(keys, append([]byte(nil), key...))
	}
	iterErr := iter.Err()
	iter.Close()
	snapshot.Discard()
	if iterErr != nil {
		return fmt.Errorf("reading the reverse document of bucket %s: %w", id16(bucketID), iterErr)
	}
	batch := n.kv.NewBatch()
	defer batch.Discard()
	for _, key := range keys {
		if err := batch.Delete(key); err != nil {
			return fmt.Errorf("deleting the reverse document of bucket %s: %w", id16(bucketID), err)
		}
	}
	if err := batch.Commit(true); err != nil {
		return fmt.Errorf("committing the delete of the reverse document of bucket %s: %w", id16(bucketID), err)
	}
	return nil
}

// ForgetDeclarationsForTest empties this node's declaration cache of database db, so the next
// declaration is fetched from the ring. A test seam: a server never calls it.
func (n *Node) ForgetDeclarationsForTest(db string) error {
	dbID, err := n.database(context.Background(), db)
	if err != nil {
		return err
	}
	n.fetcher.Forget(dbID)
	return nil
}
