package server

import (
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// describe shows a declaration (typed-fields spec §8.3 "describe bucket's
// shape", D-2, D-3; build doc TF-5 step 5.5).

func TestFieldTypeTextPrintsTheCanonicalForm(t *testing.T) {
	for _, printed := range []struct {
		declared FieldDeclaration
		want     string
	}{
		{FieldDeclaration{Type: "integer"}, "int"},
		{FieldDeclaration{Type: "Float"}, "double"},
		{FieldDeclaration{Type: "array", Elem: &FieldDeclaration{Type: "string"}}, "array<string>"},
		{FieldDeclaration{Type: "array", Elem: &FieldDeclaration{Type: "any"}}, "array"},
		{FieldDeclaration{Type: "object"}, "object"},
		{FieldDeclaration{Type: "object", Members: []FieldDeclaration{{Name: "City", Type: "string", Required: true}}}, "object { City string required }"},
		{FieldDeclaration{Type: "array", Elem: &FieldDeclaration{Type: "object", Members: []FieldDeclaration{
			{Name: "Sku", Type: "string", Required: true}, {Name: "Qty", Type: "int"},
		}}}, "array<object { Sku string required, Qty int }>"},
		{FieldDeclaration{Type: "array", Elem: &FieldDeclaration{Type: "array", Elem: &FieldDeclaration{Type: "int"}}}, "array<array<int>>"},
	} {
		if got := FieldTypeText(printed.declared); got != printed.want {
			t.Errorf("FieldTypeText(%+v) = %q, want %q", printed.declared, got, printed.want)
		}
	}
}

// userFieldsDescribed is how describe shows userFieldsOption's declaration.
func userFieldsDescribed() []FieldInfo {
	return []FieldInfo{
		{Name: "Name", Type: "string", Required: true},
		{Name: "Age", Type: "int"},
		{Name: "Active", Type: "bool"},
		{Name: "Address", Type: "object { City string required, Geo object { Lat double } }"},
		{Name: "Tags", Type: "array<string>"},
		{Name: "Any", Type: "array"},
		{Name: "Empty", Type: "object"},
	}
}

func TestDescribeBucketListsDeclaredFieldsAndMode(t *testing.T) {
	s := newTestServer(t)
	createTypedBucket(t, s, "User", userFieldsOption(), "warn")
	createTypedBucket(t, s, "Strict", bson.A{bson.M{"name": "Age", "type": "int"}}, "")
	createTestBucket(t, s, "app", "Plain", BucketTypeHash)

	described, err := s.BucketStats(BucketStatsRequest{Database: "app", Bucket: "User"})
	if err != nil {
		t.Fatalf("describing User: %v", err)
	}
	if !reflect.DeepEqual(described.Fields, userFieldsDescribed()) || described.FieldTypes != "warn" {
		t.Errorf("describe shows %+v in mode %q; want %+v in warn", described.Fields, described.FieldTypes, userFieldsDescribed())
	}
	strict, err := s.BucketStats(BucketStatsRequest{Database: "app", Bucket: "Strict"})
	if err != nil || strict.FieldTypes != "strict" || len(strict.Fields) != 1 {
		t.Errorf("describing a strict bucket: %+v, %v; want one field in strict", strict, err)
	}
	plain, err := s.BucketStats(BucketStatsRequest{Database: "app", Bucket: "Plain"})
	if err != nil || plain.Fields != nil || plain.FieldTypes != "" {
		t.Errorf("describing an undeclared bucket: fields %+v, mode %q (%v); want neither", plain.Fields, plain.FieldTypes, err)
	}
}
