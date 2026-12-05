package app

import (
	"context"
	"time"

	"github.com/skolldire/payout-router/reconciler/internal/domain/payout"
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
	Payout         payout.Payout
	Version        int64
	Attempt        payout.Attempt
	AttemptStarted time.Time
}

type WorkStore interface {
	RecordEvidence(context.Context, Claim, payout.Attempt, Evidence) error
	Schedule(context.Context, Claim, time.Time) error
	Escalate(context.Context, Claim) error
}
type ProviderGateway interface {
	Lookup(context.Context, Claim) Evidence
}
type Worker struct {
	store                    WorkStore
	gateway                  ProviderGateway
	timeBetween, reviewAfter time.Duration
}

func NewWorker(store WorkStore, gateway ProviderGateway, poll, review time.Duration) *Worker {
	return &Worker{store: store, gateway: gateway, timeBetween: poll, reviewAfter: review}
}
func (w *Worker) Reconcile(ctx context.Context, claim Claim) error {
	result := w.gateway.Lookup(ctx, claim)
	saveCtx, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer finish()
	switch result.Outcome {
	case Succeeded, Rejected, Absent:
		return w.store.RecordEvidence(saveCtx, claim, claim.Attempt, result)
	default:
		if time.Since(claim.AttemptStarted) >= w.reviewAfter {
			return w.store.Escalate(saveCtx, claim)
		}
		if err := w.store.RecordEvidence(saveCtx, claim, claim.Attempt, result); err != nil {
			return err
		}
		return w.store.Schedule(saveCtx, claim, time.Now().Add(w.timeBetween))
	}
}
