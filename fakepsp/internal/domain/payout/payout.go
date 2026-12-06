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

type AttemptState string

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

type Attempt struct {
	ID       int64        `json:"id"`
	Provider Provider     `json:"provider"`
	State    AttemptState `json:"state"`
	Key      string       `json:"-"`
}
