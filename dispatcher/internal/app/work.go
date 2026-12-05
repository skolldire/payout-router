package app

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type Outcome string

const (
	Retryable   Outcome = "retryable_not_executed"
	Ambiguous   Outcome = "ambiguous"
	Pending     Outcome = "pending"
	Rejected    Outcome = "definitive_rejection"
	Succeeded   Outcome = "succeeded"
	Absent      Outcome = "confirmed_absent"
	EarlyAbsent Outcome = "early_not_found"
)

type Evidence struct {
	Outcome          Outcome
	RetryAfter       time.Duration
	DelaySet         bool
	TechnicalFailure bool
	Err              error
}

type Claim struct {
	Payout  payout.Payout
	Version int64

	ExcludedProviders []payout.Provider
}

type SubmitCommand struct {
	Payout   payout.Payout
	Provider payout.Provider
	Key      string
}

type WorkStore interface {
	AuthorizeAttempt(context.Context, Claim, SubmitCommand) (payout.Attempt, error)
	RecordEvidence(context.Context, Claim, payout.Attempt, Evidence) error
	RecordLocal(context.Context, Claim, payout.Provider) error
	Schedule(context.Context, Claim, time.Time) error
	Exhaust(context.Context, Claim) error
}
type ProviderGateway interface {
	Submit(context.Context, SubmitCommand) Evidence
}
type DispatchStop string

const (
	DispatchLocal DispatchStop = "local_rejection"
	DispatchSafe  DispatchStop = "confirmed_non_execution"
	DispatchHalt  DispatchStop = "halt"
)

type Submitter interface {
	// Run executes attempt under provider admission and the caller's deadline.
	Run(context.Context, payout.Provider, func(context.Context) Evidence) (DispatchStop, error)
}

type Worker struct {
	store                        WorkStore
	gateway                      ProviderGateway
	submitter                    Submitter
	providers                    []payout.Provider
	dispatchTimeout, timeBetween time.Duration
}

func NewWorker(store WorkStore, gateway ProviderGateway, submitter Submitter, providers []payout.Provider, deadline, poll time.Duration) *Worker {
	return &Worker{store: store, gateway: gateway, submitter: submitter, providers: providers, dispatchTimeout: deadline, timeBetween: poll}
}

func (w *Worker) Dispatch(ctx context.Context, claim Claim) error {
	ctx, cancel := context.WithTimeout(ctx, w.dispatchTimeout)
	defer cancel()
	for _, provider := range w.providers {
		if slices.Contains(claim.ExcludedProviders, provider) {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		command := SubmitCommand{Payout: claim.Payout, Provider: provider, Key: Identity(claim.Payout.Tenant, claim.Payout.ID, string(provider))}
		stop, err := w.submitter.Run(ctx, provider, func(attemptCtx context.Context) Evidence {
			attempt, err := w.store.AuthorizeAttempt(attemptCtx, claim, command)
			if err != nil {
				return Evidence{Err: err}
			}
			evidence := w.gateway.Submit(attemptCtx, command)
			if evidence.Outcome == "" {
				evidence.Outcome = Ambiguous
			}
			saveCtx, finish := context.WithTimeout(context.WithoutCancel(attemptCtx), 2*time.Second)
			defer finish()
			if err := w.store.RecordEvidence(saveCtx, claim, attempt, evidence); err != nil {
				return Evidence{Outcome: Ambiguous, Err: errors.Join(evidence.Err, err)}
			}
			return evidence
		})
		switch stop {
		case DispatchSafe:
			continue
		case DispatchLocal:
			if recordErr := w.store.RecordLocal(ctx, claim, provider); recordErr != nil {
				return errors.Join(err, recordErr)
			}
		default:
			return err
		}
		// Local overload is transient. Try another provider within the same budget
		// and retain the reservation if every route is currently unavailable.
		if ctx.Err() != nil {
			break
		}
	}
	finishCtx, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer finish()
	if ctx.Err() == nil {
		if err := w.store.Exhaust(finishCtx, claim); !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	return w.store.Schedule(finishCtx, claim, time.Now().Add(w.timeBetween))
}
