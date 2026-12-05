package app

import "testing"

func TestIdentityAndFingerprintUseCanonicalFields(t *testing.T) {
	a := Identity("tenant", "payout", "psp-a")
	if a != Identity("tenant", "payout", "psp-a") || a == Identity("tenant", "payout", "psp-b") ||
		a == Identity("other", "payout", "psp-a") {
		t.Fatal("identity must be stable and scoped")
	}
	first, err := Fingerprint(map[string]int{"b": 2, "a": 1})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Fingerprint(map[string]int{"a": 1, "b": 2})
	if err != nil || first != second {
		t.Fatalf("fingerprint changed with key order: %s %s %v", first, second, err)
	}
	if _, err := Fingerprint(make(chan int)); err == nil {
		t.Fatal("unsupported fingerprint input was accepted")
	}
}
