package payout

import "testing"

func TestMoney(t *testing.T) {
	for _, tc := range []struct {
		m  Money
		ok bool
	}{
		{Money{1, "USD"}, true}, {Money{MaxAmount, "JPY"}, true},
		{Money{0, "USD"}, false}, {Money{-1, "USD"}, false},
		{Money{MaxAmount + 1, "USD"}, false}, {Money{1, "ZZZ"}, false},
	} {
		if (tc.m.Validate() == nil) != tc.ok {
			t.Errorf("%+v", tc)
		}
	}
}
