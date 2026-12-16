package server

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/namepolicy"
)

// validPathComponentName rejects a database or bucket name that is unsafe
// as a single path component: empty, a NUL
// byte, an absolute path, a path separator, or "." / "..". A database name is
// still a directory under the data directory; a bucket name is a key only
// (validateBucketName).
func validPathComponentName(kind, name string) error {
	return namepolicy.PathComponent(kind, name)
}

// validateBucketName checks a database and bucket name pair, as names only.
// On the shared layout (spec §14.1) a bucket is a key range and its blob
// payloads are named by its slot and id, so no bucket name is joined into a
// filesystem path any more, and the canonicalise-and-assert-inside-root check
// has nothing left to canonicalise. The name rules stay: a name that could
// traverse as a path is refused wherever a bucket is created or dropped.
func validateBucketName(database, bucket string) error {
	return legacyNameError(namepolicy.CheckBucket(database, bucket))
}

// legacyNameError turns the shared policy's violation into the error this door has always
// returned: a path-safety error wrapping namepolicy.ErrUnsafeComponent, or a *nameTooLongError.
func legacyNameError(violation *namepolicy.Violation) error {
	switch {
	case violation == nil:
		return nil
	case violation.Rule == namepolicy.RuleUnsafe:
		return violation.Err
	case violation.Rule == namepolicy.RuleTooLong:
		return &nameTooLongError{kind: violation.Kind, database: violation.Database, name: violation.Name}
	}
	return fmt.Errorf("%s name %q is not allowed", violation.Kind, violation.Name)
}
