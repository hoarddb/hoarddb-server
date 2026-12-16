//go:build !linux

package server

import "errors"

// diskStatfs is unavailable off the Linux build target it is tuned for. The
// error makes the join guard fail open (a membership change is not refused
// because headroom could not be measured) and the capacity sampler report the
// disk as unavailable rather than as empty.
func diskStatfs(dir string) (diskStat, error) {
	return diskStat{}, errors.New("disk capacity measurement is only implemented on linux")
}
