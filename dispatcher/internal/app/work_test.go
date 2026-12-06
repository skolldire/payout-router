package app

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type workDouble struct {
	calls    []string
	keys     []string
	outcomes map[payout.Provider]Outcome

	saveErr      error
	authorizeErr error
	exhaustErr   error
	local        bool
	parent       time.Time
}

func (f *workDouble) AuthorizeAttempt(_ context.Context, _ Claim, cmd SubmitCommand) (payout.Attempt, error) {
	f.calls = append(f.calls, "authorize "+string(cmd.Provider))
	f.keys = append(f.keys, cmd.Key)
	return payout.Attempt{Provider: cmd.Provider}, f.authorizeErr
}
func (f *workDouble) RecordEvidence(_ context.Context, _ Claim, _ payout.Attempt, e Evidence) error {
	f.calls = append(f.calls, "evidence "+string(e.Outcome))
	return f.saveErr
}
func (f *workDouble) Schedule(context.Context, Claim, time.Time) error {
	f.calls = append(f.calls, "schedule")
	return nil
}
func (f *workDouble) RecordLocal(_ context.Context, _ Claim, p payout.Provider) error {
	f.calls = append(f.calls, "local "+string(p))
	return nil
}
func (f *workDouble) Exhaust(context.Context, Claim) error {
	f.calls = append(f.calls, "exhaust")
	return f.exhaustErr
}
func (f *workDouble) Submit(_ context.Context, c SubmitCommand) Evidence {
	f.calls = append(f.calls, "submit "+string(c.Provider))
	return Evidence{Outcome: f.outcomes[c.Provider]}
}
func (f *workDouble) Run(ctx context.Context, p payout.Provider, attempt func(context.Context) Evidence) (DispatchStop, error) {
	deadline, _ := ctx.Deadline()
	if f.parent.IsZero() {
		f.parent = deadline
	} else if deadline != f.parent {
		panic("dispatcher extended the parent deadline")
	}
	if f.local {
		return DispatchLocal, nil
	}
	e := attempt(ctx)
	if e.Outcome == Retryable {
		return DispatchSafe, nil
	}
	return DispatchHalt, e.Err
}

func TestWorkerDispatch(t *testing.T) {
	failed := errors.New("SQL failed")
	claim := Claim{Payout: payout.Payout{Tenant: "tenant", ID: "id"}}
	for _, tc := range []struct {
		name  string
		f     workDouble
		calls []string
		want  error
	}{
		{"durable failover", workDouble{outcomes: map[payout.Provider]Outcome{"a": Retryable, "b": Succeeded}},
			[]string{"authorize a", "submit a", "evidence retryable_not_executed", "authorize b", "submit b", "evidence succeeded"}, nil},
		{"ambiguous", workDouble{outcomes: map[payout.Provider]Outcome{"a": Ambiguous}},
			[]string{"authorize a", "submit a", "evidence ambiguous"}, nil},
		{"evidence write failed", workDouble{outcomes: map[payout.Provider]Outcome{"a": Retryable}, saveErr: failed},
			[]string{"authorize a", "submit a", "evidence retryable_not_executed"}, failed},
		{"authorization failed", workDouble{authorizeErr: failed}, []string{"authorize a"}, failed},
		{"local rejection", workDouble{local: true, exhaustErr: ErrNotFound},
			[]string{"local a", "local b", "exhaust", "schedule"}, nil},
		{"all routes rejected", workDouble{outcomes: map[payout.Provider]Outcome{"a": Retryable, "b": Retryable}},
			[]string{"authorize a", "submit a", "evidence retryable_not_executed", "authorize b", "submit b", "evidence retryable_not_executed", "exhaust"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &tc.f
			worker := NewWorker(f, f, f, []payout.Provider{"a", "b"}, time.Second, time.Millisecond)
			err := worker.Dispatch(t.Context(), claim)
			if !errors.Is(err, tc.want) || !slices.Equal(f.calls, tc.calls) {
				t.Fatalf("%v, %v", f.calls, err)
			}
			if len(f.keys) == 2 && f.keys[0] == f.keys[1] {
				t.Fatal("reused key across providers")
			}
		})
	}
}
