package app

import (
	"errors"
	"strings"
	"testing"

	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

func TestAcceptanceValidation(t *testing.T) {
	valid := Order{Money: payout.Money{Amount: 1, Currency: "COP"}, Recipient: "recipient", Reference: "reference"}
	keyed := valid
	keyed.Key = "item"
	for _, tc := range []struct {
		name  string
		input Acceptance
		want  error
	}{
		{"single", Acceptance{"tenant", "key", false, []Order{valid}}, nil},
		{"batch", Acceptance{"tenant", "key", true, []Order{keyed}}, nil},
		{"duplicate", Acceptance{"tenant", "key", true, []Order{keyed, keyed}}, ErrInvalid},
		{"missing item key", Acceptance{"tenant", "key", true, []Order{valid}}, ErrInvalid},
		{"item key on single", Acceptance{"tenant", "key", false, []Order{keyed}}, ErrInvalid},
		{"invalid tenant", Acceptance{"other/tenant", "key", false, []Order{valid}}, ErrInvalid},
		{"oversized key", Acceptance{"tenant", strings.Repeat("a", 129), false, []Order{valid}}, ErrInvalid},
		{"empty", Acceptance{"tenant", "key", true, nil}, ErrInvalid},
		{"oversized batch", Acceptance{"tenant", "key", true, make([]Order, MaxBatch+1)}, ErrInvalid},
		{"zero amount", Acceptance{"tenant", "key", false, []Order{{Recipient: "recipient", Reference: "reference"}}}, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.input.Validate(); !errors.Is(err, tc.want) {
				t.Fatalf("%v", err)
			}
		})
	}
}

func TestStableIdentityAndFingerprint(t *testing.T) {
	if Identity("tenant", "payout", "a") == Identity("other", "payout", "a") ||
		Identity("a/b", "c") == Identity("a", "b/c") || Identity("x") != Identity("x") {
		t.Fatal("unexpected identity equality")
	}
	for _, v := range []any{map[string]int{"a": 1, "b": 2}, map[string]int{"b": 2, "a": 1}} {
		got, err := Fingerprint(v)
		want, _ := Fingerprint(map[string]int{"a": 1, "b": 2})
		if err != nil || got != want {
			t.Fatalf("%s %v", got, err)
		}
	}
	if _, err := Fingerprint(make(chan int)); err == nil {
		t.Fatal("accepted unmarshalable value")
	}
}
