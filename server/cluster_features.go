package server

// containsString reports whether a list holds an exact string.
func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

// createDeclaresTypedFields reports whether a create carries a typed-field
// declaration or a mode (spec §8.3; TF-10 adds a store entry's types).
func createDeclaresTypedFields(req CreateBucketRequest) bool {
	_, fields := req.Options["fields"]
	_, mode := req.Options["field_types"]
	return fields || mode
}
