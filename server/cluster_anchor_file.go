package server

import (
	"crypto/ed25519"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// clusterAnchorFile is cluster.anchor.key in a node's data directory, read and written through
// the credential-file table like auth.cluster.pepper: sealed under the node master when the node
// seals its credentials, else the 0600 plaintext form. Only the node that founds a cluster ever
// writes one; it is one file per cluster, nothing per bucket.
type clusterAnchorFile struct {
	keys    CredentialKeys
	dataDir string
}

// Load reads the anchor key. A missing file is an error that matches fs.ErrNotExist; a sealed file
// this start cannot open is the credential refusal, with its restore text.
func (f clusterAnchorFile) Load() (ed25519.PrivateKey, error) {
	plaintext, _, err := f.keys.readCredential(f.dataDir, clusterAnchorCredential)
	if err != nil {
		return nil, err
	}
	key, err := cluster.DecodeAnchorFile(plaintext)
	if err != nil {
		return nil, fmt.Errorf("%s: %w. %s", clusterAnchorCredential.path(f.dataDir), err, clusterAnchorCredential.restore)
	}
	return key, nil
}

// Store writes the anchor key durably, sealed when the node seals its credentials.
func (f clusterAnchorFile) Store(key ed25519.PrivateKey) error {
	return f.keys.writeCredential(f.dataDir, clusterAnchorCredential, cluster.EncodeAnchorFile(key))
}
