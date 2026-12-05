package psphttp

import (
	"context"
	"errors"
	"time"

	"github.com/skolldire/go-engine/circuitbreaker"
	"github.com/skolldire/go-engine/client"
	"github.com/skolldire/go-engine/concurrency"
	"github.com/skolldire/go-engine/resilience"
	"github.com/skolldire/go-engine/retry"
	"github.com/skolldire/payout-router/dispatcher/internal/app"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type Quota func(context.Context, payout.Provider) error

type Runner struct {
	cfg      resilience.Config
	limiter  *concurrency.Limiter
	breakers map[payout.Provider]*circuitbreaker.Breaker
	quota    Quota
}

type operationError struct{ evidence app.Evidence }

func (e *operationError) Error() string {
	if e.evidence.Outcome == "" {
		return "provider operation stopped before submission"
	}
	return string(e.evidence.Outcome)
}

func (e *operationError) Unwrap() error { return e.evidence.Err }

func classify(err error) retry.Decision {
	var result *operationError
	if errors.As(err, &result) {
		switch result.evidence.Outcome {
		case app.Retryable:
			return retry.DecisionRetry
		case app.Ambiguous, app.Pending:
			return retry.DecisionReconcile
		}
	}
	return retry.DecisionStop
}

func countAsTechnicalFailure(err error) bool {
	var result *operationError
	return errors.As(err, &result) && result.evidence.TechnicalFailure
}

func NewRunner(providers []payout.Provider, capacity int, timeout, attempt time.Duration, quota Quota) (*Runner, error) {
	limiter, err := concurrency.NewLimiter(concurrency.LimiterConfig{Capacity: int64(capacity)})
	if err != nil {
		return nil, err
	}
	cfg := resilience.DefaultConfig()
	cfg.Weight = 1
	cfg.TotalTimeout = timeout
	cfg.AttemptTimeout = attempt
	cfg.AdmissionTimeout = attempt
	cfg.Retry = retry.DefaultConfig()
	cfg.Retry.MaxRetries = 2
	cfg.Retry.InitialBackoff = 10 * time.Millisecond
	cfg.Retry.MaxBackoff = 100 * time.Millisecond
	cfg.Retry.Jitter = retry.JitterFull
	r := &Runner{cfg: cfg, limiter: limiter, quota: quota, breakers: make(map[payout.Provider]*circuitbreaker.Breaker, len(providers))}
	for _, p := range providers {
		bc := circuitbreaker.DefaultConfig()
		bc.Name = string(p)
		b, err := circuitbreaker.New(bc, circuitbreaker.Dependencies{Classify: countAsTechnicalFailure})
		if err != nil {
			return nil, err
		}
		r.breakers[p] = b
	}
	return r, nil
}

func (r *Runner) Run(ctx context.Context, p payout.Provider, attempt func(context.Context) app.Evidence) (app.DispatchStop, error) {
	quotaRejected := false
	var operation client.Operation[app.Evidence] = func(ctx context.Context) (app.Evidence, error) {
		if r.quota != nil {
			if err := r.quota(ctx, p); err != nil {
				quotaRejected = true
				return app.Evidence{}, &operationError{evidence: app.Evidence{Err: err}}
			}
		}
		result := attempt(ctx)
		switch result.Outcome {
		case app.Succeeded, app.Rejected:
			return result, nil
		default:
			var err error = &operationError{evidence: result}
			if result.Outcome == app.Retryable && result.DelaySet {
				err = retry.WithRetryAfter(err, result.RetryAfter)
			}
			return result, err
		}
	}
	wrapped, err := resilience.Wrap(operation, r.cfg, resilience.Dependencies{Classify: classify, Breaker: r.breakers[p], Limiter: r.limiter})
	if err != nil {
		return app.DispatchHalt, err
	}
	result, err := wrapped(ctx)
	switch {
	case errors.Is(err, retry.ErrReconciliationRequired):
		return app.DispatchHalt, err
	case quotaRejected || errors.Is(err, resilience.ErrRejected) || errors.Is(err, resilience.ErrAdmission):
		return app.DispatchLocal, err
	case result.Outcome == app.Retryable:
		return app.DispatchSafe, err
	default:
		return app.DispatchHalt, err
	}
}
