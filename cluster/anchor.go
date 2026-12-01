package cluster

import (
	"bytes"
	"crypto/ed25519"
	"fmt"
	"os"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The anchor key on the founder's disk (replication admission spec 4.14). The file holds the
// private half, so it is written 0600 and, on a server that seals its credential files, sealed
// like them (server: clusterAnchorCredential). It never enters a member row, the log or a
// snapshot: the state holds the anchor's public key, inside the genesis record, and nothing else
// of it.

// AnchorFileName is the anchor key's file in a node's data directory.
const AnchorFileName = "cluster.anchor.key"

// anchorFileMagic heads the file, so a file that is something else is refused by name.
const anchorFileMagic = "hoarddb cluster anchor v1\n"

// EncodeAnchorFile is the file's contents for key: the magic and the key's 32-byte seed.
func EncodeAnchorFile(key ed25519.PrivateKey) []byte {
	return append([]byte(anchorFileMagic), key.Seed()...)
}

// DecodeAnchorFile reads the contents EncodeAnchorFile writes.
func DecodeAnchorFile(contents []byte) (ed25519.PrivateKey, error) {
	seed, ok := bytes.CutPrefix(contents, []byte(anchorFileMagic))
	if !ok || len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("it is not a cluster anchor key: the file starts with %q and holds %d key bytes", anchorFileMagic, ed25519.SeedSize)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// AnchorFile is the anchor key kept as a plain 0600 file: the form of a node that does not seal
// its credential files.
type AnchorFile struct{ Path string }

// Load reads the key. A missing file is an error matching fs.ErrNotExist.
func (f AnchorFile) Load() (ed25519.PrivateKey, error) {
	contents, err := os.ReadFile(f.Path)
	if err != nil {
		return nil, err
	}
	key, err := DecodeAnchorFile(contents)
	if err != nil {
		return nil, fmt.Errorf("reading the anchor key %s: %w", f.Path, err)
	}
	return key, nil
}

// Store writes the key durably: it is on disk when Store returns.
func (f AnchorFile) Store(key ed25519.PrivateKey) error {
	// WriteFileDurably creates the file 0600.
	if err := storage.WriteFileDurably(f.Path, EncodeAnchorFile(key)); err != nil {
		return fmt.Errorf("writing the anchor key %s: %w", f.Path, err)
	}
	return nil
}
