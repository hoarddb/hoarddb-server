// Package processlogin gives the load generators and tools of this tree one ringclient.Login
// per account and process. A Login derives its keys with Argon2id (64 MiB) once and drops the
// password, so a tool that opens a connection per worker, or per leg, must share the Login
// instead of making one per connection: one derivation per process, not one per socket.
package processlogin

import (
	"sync"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

type account struct{ user, password string }

var (
	mu     sync.Mutex
	logins = map[account]*ringclient.Login{}
)

// For returns the process's Login for user and password, making it on the first call.
func For(user, password string) *ringclient.Login {
	mu.Lock()
	defer mu.Unlock()
	key := account{user: user, password: password}
	if login, ok := logins[key]; ok {
		return login
	}
	login := ringclient.NewLogin(user, password)
	logins[key] = login
	return login
}
