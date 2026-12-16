package server

import (
	"context"

	"github.com/hoarddb/hoarddb-server/transport"
)

// rootContext builds a context carrying an authenticated session for the
// server's configured root user ("admin", newTestServer's default config),
// the way a real AUTH'd connection's session would look once handleAuth has
// run.
func rootContext() context.Context {
	sess := &transport.Session{}
	sess.SetIdentity(transport.Identity{Username: "admin"})
	return transport.WithSession(context.Background(), sess)
}

// deepClientDocument is a document nested to exactly levels levels; at
// maxDocumentDepth it is the deepest a client may send, as the map a request
// carries.
func deepClientDocument(levels int) map[string]interface{} {
	if levels <= 1 {
		return map[string]interface{}{"n": int32(1)}
	}
	return map[string]interface{}{"n": int32(1), "a": deepClientDocument(levels - 1)}
}
