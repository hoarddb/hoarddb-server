//go:build !linux

package storage

import "fmt"

// lockDirectory has no directory lock on this platform, so the caller refuses
// the operation with its platform advice.
func lockDirectory(dir string) (release func(), held bool, err error) {
	return nil, false, fmt.Errorf("the directory %s cannot be locked on this platform", dir)
}
