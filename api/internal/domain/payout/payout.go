package payout

import (
	"errors"
	"strings"
)

const MaxAmount int64 = 1_000_000_000_000_000

// Supported currencies for the reference, in ISO 4217 codes.
const currencies = " COP USD EUR GBP JPY MXN BRL CAD AUD CHF "

type Money struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

func (m Money) Validate() error {
	if m.Amount <= 0 || m.Amount > MaxAmount {
		return errors.New("amount is outside the supported range")
	}
	if len(m.Currency) != 3 || !strings.Contains(currencies, " "+m.Currency+" ") {
		return errors.New("unsupported currency")
	}
	return nil
}

type State string

const (
	Queued       State = "queued"
	Dispatching  State = "dispatching"
	Pending      State = "pending"
	Unknown      State = "unknown"
	Succeeded    State = "succeeded"
	Failed       State = "failed"
	ManualReview State = "manual_review"
)

type AttemptState string

const (
	PossiblySent     AttemptState = "possibly_sent"
	NotExecuted      AttemptState = "not_executed"
	AttemptPending   AttemptState = "pending"
	AttemptUnknown   AttemptState = "unknown"
	Rejected         AttemptState = "rejected"
	AttemptSucceeded AttemptState = "succeeded"
)

type Provider string

type Payout struct {
	ID      string `json:"id"`
	Tenant  string `json:"-"`
	BatchID string `json:"batch_id,omitempty"`
	Money
	Recipient string `json:"-"`
	Reference string `json:"reference"`
	State     State  `json:"state"`
}

type PayoutBatch struct {
	ID       string        `json:"id"`
	Total    int           `json:"total"`
	Progress map[State]int `json:"progress,omitempty"`
}

type Attempt struct {
	ID       int64        `json:"id"`
	Provider Provider     `json:"provider"`
	State    AttemptState `json:"state"`
	Key      string       `json:"-"`
}
