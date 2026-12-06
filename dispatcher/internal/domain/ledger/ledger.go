package ledger

import "errors"

type Account string
type Kind string

const (
	Available Account = "available"
	InTransit Account = "in_transit"
	Paid      Account = "paid"

	Reserve Kind = "reserve"
	Settle  Kind = "settle"
	Reverse Kind = "reverse"
)

type Entry struct {
	Account Account `json:"account"`
	Amount  int64   `json:"amount"`
}

func Movement(kind Kind, amount int64) ([2]Entry, error) {
	if amount <= 0 {
		return [2]Entry{}, errors.New("amount must be positive")
	}
	var from, to Account
	switch kind {
	case Reserve:
		from, to = Available, InTransit
	case Settle:
		from, to = InTransit, Paid
	case Reverse:
		from, to = InTransit, Available
	default:
		return [2]Entry{}, errors.New("invalid ledger movement")
	}
	return [2]Entry{{from, -amount}, {to, amount}}, nil
}
