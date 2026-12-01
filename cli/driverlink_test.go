package cli

import (
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
)

// TestTheCLIBuildsAgainstThePooledDriver fails when go.mod pins a hoarddb-go
// older than the release that pools connections and routes to owners (v0.1.3):
// Options.PoolSize is the first symbol it added.
func TestTheCLIBuildsAgainstThePooledDriver(t *testing.T) {
	if _, found := reflect.TypeOf(ring.Options{}).FieldByName("PoolSize"); !found {
		t.Fatal("ring.Options has no PoolSize: go.mod pins a hoarddb-go older than v0.1.3. Run 'go get github.com/hoarddb/hoarddb-go@v0.1.3' in hoardDB/")
	}
}
