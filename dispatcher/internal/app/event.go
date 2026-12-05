package app

import "github.com/skolldire/payout-router/dispatcher/internal/domain/payout"

type Event struct {
	ID       string       `json:"id"`
	Tenant   string       `json:"tenant"`
	PayoutID string       `json:"payout_id"`
	State    payout.State `json:"state"`
	Version  int64        `json:"version"`
}
