package cluster

import "fmt"

// Feature is one item of the replicated vocabulary a build may write only when the cluster runs a
// version that carries it: a statement clause, a command kind, a field of a command, a value a
// command accepts, or a snapshot path. Name is the noun phrase the refusal opens with; Level is the
// cluster version that carries the item.
type Feature struct {
	Name  string
	Level uint8
}

// RequireFeature returns nil when the cluster version have carries f, and the refusal that names the
// item and the version to finalize to when it does not (cluster-version spec 7.5's baseline
// sentence). A zero Feature is carried by every version: it is how a caller with no feature asks.
// The sentence carries no quoted statement, because this release has none the quoted form could
// name; RU-4 adds the statement and the quoted fix.
func RequireFeature(have uint8, f Feature) error {
	if f.Level <= have {
		return nil
	}
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(
		"%s needs cluster version %d, and this cluster runs version %d, so it is off. Every member must run a build that supports version %d, and the cluster must then be finalized to it.",
		f.Name, f.Level, have, f.Level)}
}
