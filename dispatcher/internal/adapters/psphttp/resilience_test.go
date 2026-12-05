package psphttp

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/skolldire/go-engine/retry"
	"github.com/skolldire/payout-router/dispatcher/internal/app"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

func TestRetryAfterAndReleasedPermit(t *testing.T) {
	r, err := NewRunner([]payout.Provider{"a", "b"}, 1, time.Second, 100*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan struct{})
	finished := make(chan error, 1)
	delay := 200 * time.Millisecond
	var calls atomic.Int32
	start := time.Now()
	go func() {
		_, err := r.Run(t.Context(), "a", func(context.Context) app.Evidence {
			if calls.Add(1) == 1 {
				close(first)
				return app.Evidence{Outcome: app.Retryable, DelaySet: true, RetryAfter: delay}
			}
			return app.Evidence{Outcome: app.Succeeded}
		})
		finished <- err
	}()
	<-first
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	otherCall := false
	_, err = r.Run(ctx, "b", func(context.Context) app.Evidence {
		otherCall = true
		return app.Evidence{Outcome: app.Succeeded}
	})
	if err != nil || !otherCall || calls.Load() != 1 {
		t.Errorf("permit was not released for separate call: %v", err)
	}
	if err := <-finished; err != nil || calls.Load() != 2 || time.Since(start) < delay {
		t.Fatalf("retry calls=%d elapsed=%s error=%v", calls.Load(), time.Since(start), err)
	}
}

func TestRetryBudgetAndCancellation(t *testing.T) {
	r, err := NewRunner([]payout.Provider{"a"}, 1, time.Second, 100*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	original := errors.New("provider rejected without execution")
	count := 0
	attempt := func(context.Context) app.Evidence {
		count++
		return app.Evidence{Outcome: app.Retryable, DelaySet: true, RetryAfter: 2 * time.Second, Err: original}
	}
	stop, err := r.Run(t.Context(), "a", attempt)
	if count != 1 || stop != app.DispatchSafe || !errors.Is(err, original) {
		t.Fatalf("%d %s %v", count, stop, err)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("shutdown")
	stop, err = r.Run(ctx, "a", func(ctx context.Context) app.Evidence {
		cancel(cause)
		return app.Evidence{Outcome: app.Retryable, Err: original}
	})
	if !errors.Is(err, cause) || !errors.Is(err, original) || stop != app.DispatchSafe {
		t.Fatalf("%s %v", stop, err)
	}

	stop, err = r.Run(t.Context(), "a", func(context.Context) app.Evidence {
		return app.Evidence{Outcome: app.Ambiguous, DelaySet: true, RetryAfter: time.Millisecond, Err: original}
	})
	if stop != app.DispatchHalt || !errors.Is(err, retry.ErrReconciliationRequired) || !errors.Is(err, original) {
		t.Fatalf("%s %v", stop, err)
	}
}

func TestRetryAfterValues(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		header string
		delay  time.Duration
		ok     bool
	}{
		{"", 0, false}, {"-1", 0, false}, {"2", 2 * time.Second, true},
		{now.Add(time.Second).UTC().Format(http.TimeFormat), time.Second, true},
		{now.Add(-time.Second).UTC().Format(http.TimeFormat), 0, true},
	} {
		d, ok := retryAfter(tc.header, now)
		if d != tc.delay || ok != tc.ok {
			t.Errorf("%q: %s %v", tc.header, d, ok)
		}
	}
}
