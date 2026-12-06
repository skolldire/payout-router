package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/skolldire/payout-router/reconciler/internal/app"
	"github.com/skolldire/payout-router/reconciler/internal/domain/payout"
)

func TestReconcilerFencesOldClaimAndResolvesOnce(t *testing.T) {
	s, db := integrationStore(t)
	if _, err := db.Exec(`
 UPDATE balances SET available=80 WHERE tenant='demo' AND currency='USD';
 INSERT INTO payouts(tenant,id,currency,amount,recipient,reference,state) VALUES ('demo','existing','USD',20,'simulated','ref','dispatching');
 INSERT INTO provider_requests VALUES ('demo','existing','psp-a','stable','fingerprint');
 INSERT INTO attempts(tenant,payout_id,provider,state) VALUES ('demo','existing','psp-a','possibly_sent');
 INSERT INTO ledger_movements(tenant,payout_id,currency,kind) VALUES ('demo','existing','USD','reserve');
 INSERT INTO ledger_entries VALUES ('demo','existing','reserve','USD','available',-20),('demo','existing','reserve','USD','in_transit',20);`); err != nil {
		t.Fatal(err)
	}
	claim := func() app.Claim {
		t.Helper()
		claims, err := s.Claim(t.Context(), 1, time.Minute)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim: %+v %v", claims, err)
		}
		return claims[0]
	}
	old := claim()
	if _, err := db.Exec(`UPDATE payouts SET lease_until=clock_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	fresh := claim()
	e := app.Evidence{Outcome: app.Succeeded}
	if err := s.RecordEvidence(t.Context(), old, old.Attempt, e); !errors.Is(err, app.ErrStale) {
		t.Fatalf("old result: %v", err)
	}
	if _, err := db.Exec(`CREATE FUNCTION fail_result_event() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fail settlement'; END $$;
		CREATE TRIGGER fail_result_event AFTER INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION fail_result_event()`); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordEvidence(t.Context(), fresh, fresh.Attempt, e); err == nil {
		t.Fatal("settlement must roll back")
	}
	var open int
	if err := db.QueryRow(`SELECT count(*) FROM attempts WHERE state='possibly_sent'`).Scan(&open); err != nil || open != 1 {
		t.Fatalf("open attempts=%d: %v", open, err)
	}
	if _, err := db.Exec(`DROP TRIGGER fail_result_event ON outbox`); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordEvidence(t.Context(), fresh, fresh.Attempt, e); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordEvidence(t.Context(), fresh, fresh.Attempt, app.Evidence{Outcome: app.Rejected}); !errors.Is(err, app.ErrStale) {
		t.Fatalf("second result: %v", err)
	}
	var state payout.State
	var settlements, events int
	if err := db.QueryRow(`SELECT state,(SELECT count(*) FROM ledger_movements WHERE phase='resolution'),(SELECT count(*) FROM outbox) FROM payouts`).Scan(&state, &settlements, &events); err != nil || state != payout.Succeeded || settlements != 1 || events != 1 {
		t.Fatalf("%s %d %d %v", state, settlements, events, err)
	}
}
