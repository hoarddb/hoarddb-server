package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The helpers the cluster's user binding (ring_users_replicated.go) shares: the wire credential
// and grant forms, the codes of an AuthManager refusal, and the session-close rule of a change
// to the requester's own account.

// ringCredentialMaterial is the AuthManager form of a wire credential: the client material of the
// two keys the wire carries, unmasked, and the lengths the parameters carry. A key of the wrong
// length is left out, which validateCredentialMaterial refuses (checkUserCredential has already
// refused it on the wire).
func ringCredentialMaterial(c *wire.RingUserCredential) CredentialMaterial {
	material := CredentialMaterial{Algo: CredentialAlgo, Salt: base64.StdEncoding.EncodeToString(c.Salt),
		Params: Argon2Params{Memory: uint32(c.Memory), Iterations: uint32(c.Iterations), Parallelism: uint8(c.Parallelism),
			SaltLen: len(c.Salt), HashLen: authscram.KeyLen}}
	if len(c.StoredKey) == authscram.KeyLen && len(c.ServerKey) == authscram.KeyLen {
		material.StoredKey = base64.StdEncoding.EncodeToString(c.StoredKey)
		material.ServerKey = base64.StdEncoding.EncodeToString(c.ServerKey)
	}
	return material
}

// NewRingCredential derives the wire credential of a password on the client, with a fresh salt
// and the default work factors: only the returned material is ever sent.
func NewRingCredential(password string) (*wire.RingUserCredential, error) {
	return ringCredential(password, DefaultArgon2Params())
}

// ringCredential derives the wire credential of a password at the work factor params: the salt
// and the two SCRAM keys. SaltedPassword and ClientKey stay inside authscram.Derive's result and
// are wiped here; the wire never carries anything that can log in.
func ringCredential(password string, params Argon2Params) (*wire.RingUserCredential, error) {
	if password == "" {
		return nil, errors.New("derive credential: the password is empty")
	}
	params = params.withDefaults()
	salt := make([]byte, params.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return nil, fmt.Errorf("derive credential: generate salt: %w", err)
	}
	keys, err := authscram.Derive([]byte(password), salt, scramParams(params))
	if err != nil {
		return nil, fmt.Errorf("derive credential: %w", err)
	}
	defer clearKeys(&keys)
	return &wire.RingUserCredential{Algo: wire.RingCredentialAlgo, Salt: salt, StoredKey: bytes.Clone(keys.StoredKey[:]),
		ServerKey: bytes.Clone(keys.ServerKey[:]), Memory: int64(params.Memory),
		Iterations: int64(params.Iterations), Parallelism: int32(params.Parallelism)}, nil
}

func ringGrants(grants []wire.RingUserGrant) []Grant {
	out := make([]Grant, len(grants))
	for i, grant := range grants {
		out[i] = Grant{Role: grant.Role, DB: grant.DB}
	}
	return out
}

// ringUserRefusal gives an AuthManager error the ring code ring-user-store.md 4.2 gives the same
// refusal in the cluster, so both bindings answer one command alike; the text is the
// AuthManager's. An error it does not know stays as it is (UNAVAILABLE with its text).
func ringUserRefusal(err error) error {
	var coded *cluster.Error
	if errors.As(err, &coded) {
		return err
	}
	code := cluster.Code(0)
	switch {
	case errors.Is(err, ErrUserNotFound):
		code = cluster.CodeNotFound
	case errors.Is(err, ErrPermissionDenied):
		code = cluster.CodePermissionDenied
	case errors.Is(err, ErrUserExists):
		code = cluster.CodeUserExists
	case errors.Is(err, ErrUserDroppedSince), errors.Is(err, ErrSaltReused), errors.Is(err, ErrUserVersion):
		// Exit 8: rerunning the statement reads its fences and draws a salt again, so a retry can succeed.
		code = cluster.CodeConflict
	case errors.Is(err, ErrLastAdmin), errors.Is(err, ErrTooManyUsers),
		errors.Is(err, ErrUnknownRole), errors.Is(err, ErrTooManyGrants), errors.Is(err, ErrCredentialInvalid), errors.Is(err, ErrUsernameRequired), errors.Is(err, ErrReservedUsername), errors.Is(err, ErrUsernameInvalid):
		// Exit 2: a retry is refused the same way until something else changes.
		code = cluster.CodeInvalidArgument
	default:
		return err
	}
	return &cluster.Error{Code: code, Message: err.Error()}
}

// ownSessionEndsAfterReply marks the requesting session, when it is the account being changed, to
// be closed after its reply rather than by this change's close pass: the requester learns the
// outcome and its session still ends (BUG-1007). A nil return means the change is another
// account's, so nothing special applies.
func ownSessionEndsAfterReply(ctx context.Context, name string) *transport.Session {
	if name == "" || sessionUser(ctx) != name {
		return nil
	}
	sess, ok := transport.SessionFromContext(ctx)
	if !ok || sess == nil {
		return nil
	}
	sess.EndAfterReply()
	return sess
}

// undoEndAfterReply clears the mark of a change that was refused: nothing happened, so the
// session goes on as before.
func undoEndAfterReply(sess *transport.Session) {
	if sess != nil {
		sess.UndoEndAfterReply()
	}
}
