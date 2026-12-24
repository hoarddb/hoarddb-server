package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestFirstRunBuildStepUsesMakeBuild is BUG-1215's acceptance test: the first
// build step in README.md and the getting-started user page must run `make build`
// so the binaries carry the version and commit. A plain `go build` leaves both
// reporting `devel`; the pages may mention it as an alternative, but must not
// present it as the build step.
func TestFirstRunBuildStepUsesMakeBuild(t *testing.T) {
	for _, page := range []string{"README.md", "docs/user/getting-started.md"} {
		body := string(repofile.Read(t, page))
		block, ok := firstBuildBlock(body)
		if !ok {
			t.Errorf("%s has no fenced build block containing `make build` or `go build`", page)
			continue
		}
		var hasMake, hasGo bool
		for _, line := range block {
			fields := strings.Fields(line)
			if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
				continue
			}
			switch fields[0] {
			case "make":
				if len(fields) > 1 && fields[1] == "build" {
					hasMake = true
				}
			case "go":
				if len(fields) > 1 && fields[1] == "build" {
					hasGo = true
				}
			}
		}
		if hasGo || !hasMake {
			t.Errorf("%s first build step must be `make build` (stamped version), not `go build`:\n  %s",
				page, strings.Join(block, "\n  "))
		}
	}
}

// firstBuildBlock returns the lines of the first fenced code block that contains
// a `make build` or `go build` command line.
func firstBuildBlock(body string) ([]string, bool) {
	var block []string
	inFence := false
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			if inFence {
				for _, l := range block {
					fields := strings.Fields(l)
					if len(fields) >= 2 && (fields[0] == "make" || fields[0] == "go") && fields[1] == "build" {
						return block, true
					}
				}
				block = nil
			}
			inFence = !inFence
			continue
		}
		if inFence {
			block = append(block, line)
		}
	}
	return nil, false
}
