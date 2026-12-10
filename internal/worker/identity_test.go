package worker

import "testing"

func TestNewPoolGeneratesUniqueInstanceIDs(t *testing.T) {
	first := NewPool(nil, 1)
	second := NewPool(nil, 1)

	if first.instanceID == "" {
		t.Fatal("expected a non-empty instance ID")
	}

	if second.instanceID == "" {
		t.Fatal("expected a non-empty instance ID")
	}

	if first.instanceID == second.instanceID {
		t.Fatalf(
			"expected unique instance IDs, got %q",
			first.instanceID,
		)
	}
}
