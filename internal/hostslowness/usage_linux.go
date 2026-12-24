//go:build linux

package hostslowness

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// taskDir lists this process's threads; each has a schedstat file whose first two fields
// are the nanoseconds the thread has run and the nanoseconds it has waited on a run queue.
const taskDir = "/proc/self/task"

// Read is this process's Usage now, summed over every thread it has. One thread is not
// enough: the Go runtime moves goroutines between threads, and the main thread of a test
// binary mostly sleeps. A kernel built without scheduler statistics has no such files and
// reads as the zero Usage.
func Read() Usage { return readTasks(taskDir) }

func readTasks(dir string) Usage {
	threads, err := os.ReadDir(dir)
	if err != nil {
		// No task list is no record, which Stretch reads as a quiet host.
		return Usage{}
	}
	var total Usage
	for _, thread := range threads {
		text, err := os.ReadFile(filepath.Join(dir, thread.Name(), "schedstat"))
		if err != nil {
			// The thread exited between the listing and the read; its time is gone with it.
			continue
		}
		fields := strings.Fields(string(text))
		if len(fields) < 2 {
			continue
		}
		ran, ranErr := strconv.ParseInt(fields[0], 10, 64)
		waited, waitedErr := strconv.ParseInt(fields[1], 10, 64)
		if ranErr != nil || waitedErr != nil {
			continue
		}
		total.CPU += time.Duration(ran)
		total.Waited += time.Duration(waited)
	}
	return total
}
