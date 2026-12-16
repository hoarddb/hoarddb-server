package server

// The declarations a spread template's part is created with. The spread
// router is reached only through the single-engine handler, which a ring node
// refuses; this file goes with it.

// PartIndexSpec is one index descriptor a spread part is created with: the
// template's declaration, without a state.
type PartIndexSpec struct {
	ID                 int32    `bson:"id" json:"id"`
	Name               string   `bson:"name" json:"name"`
	Fields             []string `bson:"fields" json:"fields"`
	Unique             bool     `bson:"unique,omitempty" json:"unique,omitempty"`
	ExpireAfterSeconds *int64   `bson:"expire_after_seconds,omitempty" json:"expire_after_seconds,omitempty"`
}

// PartStore is one declared store field a spread part is created with: its
// name, its engine and, for an L3 store, the name of the L2 store it is
// declared on.
type PartStore struct {
	Name   string `bson:"name" json:"name"`
	Engine string `bson:"engine" json:"engine"`
	Parent string `bson:"parent,omitempty" json:"parent,omitempty"`
}

// partIndexOptions builds the CreateBucketRequest.Options shape
// parseIndexSpecs (server/index_declaration.go) accepts, from a plain index
// name list or from descriptors, or nil for no declared indexes. Descriptors,
// when present, are declared instead, in id order, so a unique index stays
// unique and every id stays its template's.
func partIndexOptions(indexes []string, specs []PartIndexSpec) map[string]interface{} {
	if len(specs) > 0 {
		declared := make([]interface{}, 0, len(specs))
		for _, spec := range specs {
			index := map[string]interface{}{"fields": spec.Fields, "name": spec.Name}
			if spec.Unique {
				index["unique"] = true
			}
			if spec.ExpireAfterSeconds != nil {
				index["expire_after_seconds"] = *spec.ExpireAfterSeconds
			}
			declared = append(declared, index)
		}
		return map[string]interface{}{"indices": declared}
	}
	if len(indexes) == 0 {
		return nil
	}
	return map[string]interface{}{"indices": indexes}
}

// partStoreDeclarations is the declaration list, nested by parent name,
// of the stores declared on parent's elements ("" for the documents).
func partStoreDeclarations(stores []PartStore, parent string) []interface{} {
	var declared []interface{}
	for _, field := range stores {
		if field.Parent != parent {
			continue
		}
		entry := map[string]interface{}{"name": field.Name, "engine": field.Engine}
		if nested := partStoreDeclarations(stores, field.Name); len(nested) > 0 {
			entry["fields"] = nested
		}
		declared = append(declared, entry)
	}
	return declared
}

// partNodeLabel names this node in a part read's refusal.
func partNodeLabel(s *Server) string {
	if s.config.Server.NodeID == "" {
		return "this node"
	}
	return s.config.Server.NodeID
}
