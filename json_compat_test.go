package dalgo2sql

import (
	"errors"
	"testing"
)

type compatibilityNumber int

func (*compatibilityNumber) MarshalJSON() ([]byte, error) {
	return nil, errors.New("nonaddressable pointer method must not run")
}

func TestNormalizedNumberPreservesLegacyMethodDispatch(t *testing.T) {
	// Portable named numbers have always been accepted by value. JSON v2's
	// default pointer-method dispatch would call this method and reject them.
	got, err := normalizedNumber(compatibilityNumber(7))
	if err != nil {
		t.Fatal(err)
	}
	if got != 7 {
		t.Fatalf("normalized number = %v, want 7", got)
	}
}
