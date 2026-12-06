package ledger

import "testing"

func TestMovement(t *testing.T) {
	for _, kind := range []Kind{Reserve, Settle, Reverse} {
		entries, err := Movement(kind, 42)
		if err != nil || entries[0].Amount+entries[1].Amount != 0 || entries[0].Account == entries[1].Account {
			t.Fatalf("%s: %v %v", kind, entries, err)
		}
	}
	if _, err := Movement(Reserve, 0); err == nil {
		t.Fatal("accepted zero amount")
	}
	if _, err := Movement("bogus", 1); err == nil {
		t.Fatal("accepted invalid kind")
	}
}
