package app

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/skolldire/payout-router/reconciler/internal/domain/payout"
)

type workDouble struct {
	calls   []string
	lookup  Outcome
	saveErr error
}

func (f *workDouble) RecordEvidence(_ context.Context, _ Claim, _ payout.Attempt, e Evidence) error {
	f.calls = append(f.calls, "evidence "+string(e.Outcome))
	return f.saveErr
}
func (f *workDouble) Schedule(context.Context, Claim, time.Time) error {
	f.calls = append(f.calls, "schedule")
	return nil
}
func (f *workDouble) Escalate(context.Context, Claim) error {
	f.calls = append(f.calls, "escalate")
	return nil
}
func (f *workDouble) Lookup(_ context.Context, c Claim) Evidence {
	f.calls = append(f.calls, "lookup "+string(c.Attempt.Provider))
	return Evidence{Outcome: f.lookup}
}
func TestWorkerReconcile(t *testing.T) {
	for _, tc := range []struct {
		outcome Outcome
		age     time.Duration
		want    []string
	}{
		{Succeeded, 0, []string{"lookup a", "evidence succeeded"}},
		{Rejected, 0, []string{"lookup a", "evidence definitive_rejection"}},
		{Absent, 0, []string{"lookup a", "evidence confirmed_absent"}},
		{EarlyAbsent, 0, []string{"lookup a", "evidence early_not_found", "schedule"}},
		{Pending, 2 * time.Second, []string{"lookup a", "escalate"}},
	} {
		f := &workDouble{lookup: tc.outcome}
		worker := NewWorker(f, f, time.Millisecond, time.Second)
		claim := Claim{Attempt: payout.Attempt{Provider: "a"}, AttemptStarted: time.Now().Add(-tc.age)}
		if err := worker.Reconcile(t.Context(), claim); err != nil || !slices.Equal(f.calls, tc.want) {
			t.Fatalf("%s: %v %v", tc.outcome, f.calls, err)
		}
	}
}
